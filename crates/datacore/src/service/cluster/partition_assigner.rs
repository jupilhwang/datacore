// Partition assigner with round-robin, range, and sticky strategies.

use crate::domain::{
    AssignmentStrategy, BrokerInfo, BrokerStatus, PartitionAssignerConfig, PartitionAssignment,
};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn active_sorted(mut brokers: Vec<BrokerInfo>) -> Vec<BrokerInfo> {
    brokers.retain(|b| b.status == BrokerStatus::active);
    brokers.sort_by_key(|b| b.broker_id);
    brokers
}

fn make_assignment(
    topic_name: &str,
    partition: i32,
    brokers: &[BrokerInfo],
    start: usize,
    replication: usize,
    epoch: i32,
) -> PartitionAssignment {
    let n = brokers.len();
    let mut replicas = Vec::new();
    for i in 0..replication.min(n) {
        let id = brokers[(start + i) % n].broker_id;
        if !replicas.contains(&id) {
            replicas.push(id);
        }
    }
    let preferred = replicas.first().copied().unwrap_or(-1);
    let now = now_ms();
    PartitionAssignment {
        topic_name: topic_name.to_string(),
        topic_id: topic_name.as_bytes().to_vec(),
        partition,
        preferred_broker: preferred,
        replica_brokers: replicas.clone(),
        isr_brokers: replicas,
        partition_epoch: epoch,
        assigned_at: now,
        reassigned_at: now,
    }
}

impl PartitionAssigner {
    pub fn set_logger(&mut self, logger: Box<dyn crate::service::port::LoggerPort>) {
        self.logger = logger;
    }

    pub fn set_metrics(
        &mut self,
        assignments_total: Box<dyn crate::service::port::CounterMetric>,
        rebalance_total: Box<dyn crate::service::port::CounterMetric>,
        rebalance_duration_ms: Box<dyn crate::service::port::HistogramMetric>,
        assignment_changes_total: Box<dyn crate::service::port::CounterMetric>,
    ) {
        self.assignments_total = assignments_total;
        self.rebalance_total = rebalance_total;
        self.rebalance_duration_ms = rebalance_duration_ms;
        self.assignment_changes_total = assignment_changes_total;
    }

    pub fn assign_partitions(
        &mut self,
        topic_name: String,
        partition_count: isize,
        brokers: Vec<BrokerInfo>,
    ) -> Result<Vec<PartitionAssignment>, String> {
        let brokers = active_sorted(brokers);
        if brokers.is_empty() {
            return Err("no active brokers available".to_string());
        }
        if partition_count <= 0 {
            return Ok(Vec::new());
        }
        let replication = 3usize;
        let assignments: Vec<PartitionAssignment> = (0..partition_count)
            .map(|p| {
                make_assignment(
                    &topic_name,
                    p as i32,
                    &brokers,
                    p as usize % brokers.len(),
                    replication,
                    1,
                )
            })
            .collect();
        self.assignments_total.inc_by(assignments.len() as f64);
        if let Some(port) = self.assignment_port.as_mut() {
            for a in &assignments {
                port.update_partition_assignment(a.clone())?;
            }
        }
        Ok(assignments)
    }

    pub fn rebalance_partitions(
        &mut self,
        topic_name: String,
        active_brokers: Vec<BrokerInfo>,
    ) -> Result<Vec<PartitionAssignment>, String> {
        let brokers = active_sorted(active_brokers);
        if brokers.is_empty() {
            return Err("no active brokers available".to_string());
        }
        let current = self
            .assignment_port
            .as_mut()
            .and_then(|p| p.list_partition_assignments(topic_name.clone()).ok())
            .unwrap_or_default();
        let result = self.do_rebalance(topic_name, current, brokers);
        if let Some(port) = self.assignment_port.as_mut() {
            for a in &result {
                port.update_partition_assignment(a.clone())?;
            }
        }
        Ok(result)
    }

    pub fn do_rebalance(
        &mut self,
        topic_name: String,
        current: Vec<PartitionAssignment>,
        brokers: Vec<BrokerInfo>,
    ) -> Vec<PartitionAssignment> {
        let start = std::time::Instant::now();
        let result =
            if self.config.sticky_assign || self.config.strategy == AssignmentStrategy::sticky {
                self.rebalance_sticky(topic_name, current.clone(), brokers)
            } else if self.config.strategy == AssignmentStrategy::range {
                self.rebalance_range(topic_name, current.clone(), brokers)
            } else {
                self.rebalance_round_robin(topic_name, current.clone(), brokers)
            };
        let changes = result
            .iter()
            .filter(|a| {
                current
                    .iter()
                    .find(|c| c.partition == a.partition)
                    .map(|c| c.preferred_broker != a.preferred_broker)
                    .unwrap_or(true)
            })
            .count();
        self.rebalance_total.inc();
        self.assignment_changes_total.inc_by(changes as f64);
        self.rebalance_duration_ms
            .observe(start.elapsed().as_millis() as f64);
        result
    }

    pub fn rebalance_round_robin(
        &mut self,
        topic_name: String,
        current: Vec<PartitionAssignment>,
        brokers: Vec<BrokerInfo>,
    ) -> Vec<PartitionAssignment> {
        let brokers = active_sorted(brokers);
        if brokers.is_empty() {
            return current;
        }
        let mut partitions: Vec<i32> = current.iter().map(|a| a.partition).collect();
        partitions.sort();
        partitions.dedup();
        if partitions.is_empty() {
            return current;
        }
        partitions
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let epoch = current
                    .iter()
                    .find(|c| c.partition == *p)
                    .map(|c| c.partition_epoch + 1)
                    .unwrap_or(1);
                make_assignment(&topic_name, *p, &brokers, i % brokers.len(), 3, epoch)
            })
            .collect()
    }

    pub fn rebalance_range(
        &mut self,
        topic_name: String,
        current: Vec<PartitionAssignment>,
        brokers: Vec<BrokerInfo>,
    ) -> Vec<PartitionAssignment> {
        let brokers = active_sorted(brokers);
        if brokers.is_empty() {
            return current;
        }
        let mut partitions: Vec<i32> = current.iter().map(|a| a.partition).collect();
        partitions.sort();
        partitions.dedup();
        let n = partitions.len();
        let b = brokers.len();
        let per = n / b;
        let extra = n % b;
        let mut out = Vec::new();
        let mut idx = 0usize;
        for (bi, _broker) in brokers.iter().enumerate() {
            let count = per + if bi < extra { 1 } else { 0 };
            for p in partitions.iter().skip(idx).take(count) {
                let epoch = current
                    .iter()
                    .find(|c| c.partition == *p)
                    .map(|c| c.partition_epoch + 1)
                    .unwrap_or(1);
                out.push(make_assignment(&topic_name, *p, &brokers, bi, 3, epoch));
            }
            idx += count;
        }
        out
    }

    pub fn rebalance_sticky(
        &mut self,
        topic_name: String,
        current: Vec<PartitionAssignment>,
        brokers: Vec<BrokerInfo>,
    ) -> Vec<PartitionAssignment> {
        let brokers = active_sorted(brokers);
        if brokers.is_empty() {
            return current;
        }
        let mut partitions: Vec<i32> = current.iter().map(|a| a.partition).collect();
        partitions.sort();
        partitions.dedup();
        let mut load: std::collections::HashMap<i32, usize> =
            brokers.iter().map(|b| (b.broker_id, 0usize)).collect();
        let mut out: Vec<PartitionAssignment> = Vec::new();
        let mut unassigned: Vec<i32> = Vec::new();
        for p in &partitions {
            let existing = current.iter().find(|c| c.partition == *p);
            let keep = existing.and_then(|c| {
                if load.contains_key(&c.preferred_broker) {
                    Some((c.preferred_broker, c.partition_epoch + 1))
                } else {
                    None
                }
            });
            if let Some((broker_id, epoch)) = keep {
                *load.get_mut(&broker_id).unwrap() += 1;
                let idx = brokers
                    .iter()
                    .position(|b| b.broker_id == broker_id)
                    .unwrap_or(0);
                let mut a = make_assignment(&topic_name, *p, &brokers, idx, 3, epoch);
                a.preferred_broker = broker_id;
                out.push(a);
            } else {
                unassigned.push(*p);
            }
        }
        for p in unassigned {
            let idx = brokers
                .iter()
                .enumerate()
                .min_by_key(|(_, b)| (load[&b.broker_id], b.broker_id))
                .map(|(i, _)| i)
                .unwrap_or(0);
            let broker_id = brokers[idx].broker_id;
            *load.get_mut(&broker_id).unwrap() += 1;
            let epoch = current
                .iter()
                .find(|c| c.partition == p)
                .map(|c| c.partition_epoch + 1)
                .unwrap_or(1);
            out.push(make_assignment(&topic_name, p, &brokers, idx, 3, epoch));
        }
        out.sort_by_key(|a| a.partition);
        out
    }

    pub fn rebalance_even_distribution(
        &mut self,
        current: Vec<PartitionAssignment>,
        brokers: Vec<BrokerInfo>,
        target: isize,
        extra: isize,
    ) -> Vec<PartitionAssignment> {
        let brokers = active_sorted(brokers);
        if brokers.is_empty() || current.is_empty() {
            return current;
        }
        let topic_name = current[0].topic_name.clone();
        let mut out = Vec::new();
        let mut idx = 0usize;
        for (bi, _) in brokers.iter().enumerate() {
            let count = target + if (bi as isize) < extra { 1 } else { 0 };
            for _ in 0..count {
                if idx >= current.len() {
                    break;
                }
                let old = &current[idx];
                out.push(make_assignment(
                    &topic_name,
                    old.partition,
                    &brokers,
                    bi,
                    3,
                    old.partition_epoch + 1,
                ));
                idx += 1;
            }
        }
        while idx < current.len() {
            let old = &current[idx];
            let bi = idx % brokers.len();
            out.push(make_assignment(
                &topic_name,
                old.partition,
                &brokers,
                bi,
                3,
                old.partition_epoch + 1,
            ));
            idx += 1;
        }
        out
    }

    pub fn get_partition_leader(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<i32, String> {
        let a = self.get_partition_assignment(topic_name, partition)?;
        Ok(a.preferred_broker)
    }

    pub fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        self.assignment_port
            .as_mut()
            .ok_or_else(|| "partition assignment port not configured".to_string())?
            .get_partition_assignment(topic_name, partition)
    }

    pub fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        self.assignment_port
            .as_mut()
            .ok_or_else(|| "partition assignment port not configured".to_string())?
            .list_partition_assignments(topic_name)
    }

    pub fn set_strategy(&mut self, strategy: AssignmentStrategy) {
        self.config.strategy = strategy;
    }

    pub fn set_sticky_assign(&mut self, enabled: bool) {
        self.config.sticky_assign = enabled;
    }
}

pub struct PartitionAssigner {
    pub broker_id: i32,
    pub cluster_id: String,
    pub config: PartitionAssignerConfig,
    pub assignment_port: Option<Box<dyn crate::service::port::PartitionAssignmentPort>>,
    pub broker_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    pub lock: std::sync::RwLock<()>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
    pub assignments_total: Box<dyn crate::service::port::CounterMetric>,
    pub rebalance_total: Box<dyn crate::service::port::CounterMetric>,
    pub rebalance_duration_ms: Box<dyn crate::service::port::HistogramMetric>,
    pub assignment_changes_total: Box<dyn crate::service::port::CounterMetric>,
}

pub struct PartitionAssignerServiceConfig {
    pub broker_id: i32,
    pub strategy: AssignmentStrategy,
    pub rack_aware: bool,
    pub sticky_assign: bool,
    pub min_partitions_per_broker: i32,
    pub cluster_id: String,
}

pub fn new_partition_assigner(
    config: PartitionAssignerServiceConfig,
    assignment_port: Option<Box<dyn crate::service::port::PartitionAssignmentPort>>,
    broker_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
) -> Box<PartitionAssigner> {
    Box::new(PartitionAssigner {
        broker_id: config.broker_id,
        cluster_id: config.cluster_id,
        config: PartitionAssignerConfig {
            strategy: config.strategy,
            rack_aware: config.rack_aware,
            sticky_assign: config.sticky_assign,
        },
        assignment_port,
        broker_port,
        lock: std::sync::RwLock::new(()),
        logger: crate::service::port::logger_port::new_noop_logger(),
        assignments_total: crate::service::port::metrics_port::new_noop_counter(),
        rebalance_total: crate::service::port::metrics_port::new_noop_counter(),
        rebalance_duration_ms: crate::service::port::metrics_port::new_noop_histogram(),
        assignment_changes_total: crate::service::port::metrics_port::new_noop_counter(),
    })
}

pub struct BrokerChanges {
    pub reason: String,
    pub added: Vec<BrokerInfo>,
    pub removed: Vec<BrokerInfo>,
}

pub fn assignment_strategy_to_string(s: AssignmentStrategy) -> String {
    match s {
        AssignmentStrategy::round_robin => "round_robin",
        AssignmentStrategy::range => "range",
        AssignmentStrategy::sticky => "sticky",
    }
    .to_string()
}
