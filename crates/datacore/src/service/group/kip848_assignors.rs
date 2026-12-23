// Server-side assignors for KIP-848 consumer groups.

use crate::service::group::{MemberSubscription, TopicMetadata, TopicPartition};
use std::collections::{HashMap, HashSet};

fn member_topics(m: &MemberSubscription) -> HashSet<String> {
    m.topics.iter().cloned().collect()
}

fn topic_partitions(topic: &TopicMetadata) -> Vec<TopicPartition> {
    (0..topic.partition_count.max(0))
        .map(|p| TopicPartition {
            topic_id: topic.topic_id.clone(),
            topic_name: topic.topic_name.clone(),
            partition: p as i32,
        })
        .collect()
}

fn range_assign(
    members: &[MemberSubscription],
    topics: &HashMap<String, TopicMetadata>,
) -> HashMap<String, Vec<TopicPartition>> {
    let mut result: HashMap<String, Vec<TopicPartition>> = members
        .iter()
        .map(|m| (m.member_id.clone(), Vec::new()))
        .collect();
    let mut topic_names: Vec<&String> = topics.keys().collect();
    topic_names.sort();
    for topic_name in topic_names {
        let meta = &topics[topic_name];
        let parts = topic_partitions(meta);
        if parts.is_empty() {
            continue;
        }
        let mut eligible: Vec<&MemberSubscription> = members
            .iter()
            .filter(|m| m.topics.contains(topic_name))
            .collect();
        eligible.sort_by(|a, b| a.member_id.cmp(&b.member_id));
        if eligible.is_empty() {
            continue;
        }
        let per = parts.len() / eligible.len();
        let extra = parts.len() % eligible.len();
        let mut idx = 0;
        for (i, m) in eligible.iter().enumerate() {
            let count = per + if i < extra { 1 } else { 0 };
            if let Some(out) = result.get_mut(&m.member_id) {
                out.extend(parts[idx..idx + count].iter().cloned());
            }
            idx += count;
        }
    }
    result
}

fn round_robin_assign(
    members: &[MemberSubscription],
    topics: &HashMap<String, TopicMetadata>,
) -> HashMap<String, Vec<TopicPartition>> {
    let mut result: HashMap<String, Vec<TopicPartition>> = members
        .iter()
        .map(|m| (m.member_id.clone(), Vec::new()))
        .collect();
    let mut sorted: Vec<&MemberSubscription> = members.iter().collect();
    sorted.sort_by(|a, b| a.member_id.cmp(&b.member_id));
    if sorted.is_empty() {
        return result;
    }
    let mut topic_names: Vec<&String> = topics.keys().collect();
    topic_names.sort();
    let mut cursor = 0usize;
    for topic_name in topic_names {
        let parts = topic_partitions(&topics[topic_name]);
        for part in parts {
            let mut assigned = false;
            for _ in 0..sorted.len() {
                let m = sorted[cursor % sorted.len()];
                cursor += 1;
                if m.topics.contains(topic_name) {
                    result.get_mut(&m.member_id).unwrap().push(part.clone());
                    assigned = true;
                    break;
                }
            }
            let _ = assigned;
        }
    }
    result
}

fn sticky_assign(
    members: &[MemberSubscription],
    topics: &HashMap<String, TopicMetadata>,
) -> HashMap<String, Vec<TopicPartition>> {
    let mut result: HashMap<String, Vec<TopicPartition>> = members
        .iter()
        .map(|m| (m.member_id.clone(), Vec::new()))
        .collect();
    let mut valid: HashSet<(String, i32)> = HashSet::new();
    let mut all_parts: Vec<TopicPartition> = Vec::new();
    let mut topic_names: Vec<&String> = topics.keys().collect();
    topic_names.sort();
    for topic_name in topic_names {
        let parts = topic_partitions(&topics[topic_name]);
        for p in &parts {
            valid.insert((p.topic_name.clone(), p.partition));
        }
        all_parts.extend(parts);
    }
    let mut assigned: HashSet<(String, i32)> = HashSet::new();
    for m in members {
        for owned in &m.owned_partitions {
            let key = (owned.topic_name.clone(), owned.partition);
            if valid.contains(&key) && m.topics.contains(&owned.topic_name) && assigned.insert(key)
            {
                result.get_mut(&m.member_id).unwrap().push(owned.clone());
            }
        }
    }
    let mut sorted: Vec<&MemberSubscription> = members.iter().collect();
    sorted.sort_by(|a, b| a.member_id.cmp(&b.member_id));
    if sorted.is_empty() {
        return result;
    }
    let mut cursor = 0usize;
    for part in all_parts {
        if assigned.contains(&(part.topic_name.clone(), part.partition)) {
            continue;
        }
        for _ in 0..sorted.len() {
            let m = sorted[cursor % sorted.len()];
            cursor += 1;
            if m.topics.contains(&part.topic_name) {
                assigned.insert((part.topic_name.clone(), part.partition));
                result.get_mut(&m.member_id).unwrap().push(part.clone());
                break;
            }
        }
    }
    result
}

impl RangeAssignor {
    pub fn name(&self) -> String {
        "range".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        Ok(range_assign(&members, &topics))
    }
}

impl RoundRobinAssignor {
    pub fn name(&self) -> String {
        "roundrobin".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        Ok(round_robin_assign(&members, &topics))
    }
}

impl StickyAssignor {
    pub fn name(&self) -> String {
        "sticky".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        Ok(sticky_assign(&members, &topics))
    }
}

impl CooperativeStickyAssignor {
    pub fn name(&self) -> String {
        "cooperative-sticky".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        self.inner.assign(members, topics)
    }
}

impl UniformAssignor {
    pub fn name(&self) -> String {
        "uniform".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        Ok(round_robin_assign(&members, &topics))
    }
}

impl crate::service::group::ServerAssignor for RangeAssignor {
    fn name(&mut self) -> String {
        RangeAssignor::name(self)
    }
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        RangeAssignor::assign(self, members, topics)
    }
}

impl crate::service::group::ServerAssignor for RoundRobinAssignor {
    fn name(&mut self) -> String {
        RoundRobinAssignor::name(self)
    }
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        RoundRobinAssignor::assign(self, members, topics)
    }
}

impl crate::service::group::ServerAssignor for StickyAssignor {
    fn name(&mut self) -> String {
        StickyAssignor::name(self)
    }
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        StickyAssignor::assign(self, members, topics)
    }
}

impl crate::service::group::ServerAssignor for CooperativeStickyAssignor {
    fn name(&mut self) -> String {
        CooperativeStickyAssignor::name(self)
    }
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        CooperativeStickyAssignor::assign(self, members, topics)
    }
}

impl crate::service::group::ServerAssignor for UniformAssignor {
    fn name(&mut self) -> String {
        UniformAssignor::name(self)
    }
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: HashMap<String, TopicMetadata>,
    ) -> Result<HashMap<String, Vec<TopicPartition>>, String> {
        UniformAssignor::assign(self, members, topics)
    }
}

pub struct RangeAssignor {}

pub fn new_range_assignor() -> Box<RangeAssignor> {
    Box::new(RangeAssignor {})
}

pub struct RoundRobinAssignor {}

pub fn new_round_robin_assignor() -> Box<RoundRobinAssignor> {
    Box::new(RoundRobinAssignor {})
}

pub struct StickyAssignor {}

pub fn new_sticky_assignor() -> Box<StickyAssignor> {
    Box::new(StickyAssignor {})
}

pub struct CooperativeStickyAssignor {
    pub inner: Box<StickyAssignor>,
}

pub fn new_cooperative_sticky_assignor() -> Box<CooperativeStickyAssignor> {
    Box::new(CooperativeStickyAssignor {
        inner: new_sticky_assignor(),
    })
}

pub struct UniformAssignor {}

pub fn new_uniform_assignor() -> Box<UniformAssignor> {
    Box::new(UniformAssignor {})
}
