// Simple share group assignor (round-robin over subscribed members).

use crate::domain::SharePartitionAssignment;
use std::collections::HashMap;

impl ShareGroupSimpleAssignor {
    pub fn name(&self) -> String {
        "simple".to_string()
    }
    pub fn assign(
        &self,
        members: Vec<ShareMemberSubscription>,
        topics: HashMap<String, ShareTopicMetadata>,
    ) -> HashMap<String, Vec<SharePartitionAssignment>> {
        let mut result: HashMap<String, Vec<SharePartitionAssignment>> = members
            .iter()
            .map(|m| (m.member_id.clone(), Vec::new()))
            .collect();
        let mut sorted: Vec<&ShareMemberSubscription> = members.iter().collect();
        sorted.sort_by(|a, b| a.member_id.cmp(&b.member_id));
        if sorted.is_empty() {
            return result;
        }
        let mut topic_names: Vec<&String> = topics.keys().collect();
        topic_names.sort();
        let mut cursor = 0usize;
        for topic_name in topic_names {
            let meta = &topics[topic_name];
            let eligible: Vec<&ShareMemberSubscription> = sorted
                .iter()
                .copied()
                .filter(|m| m.topics.contains(topic_name))
                .collect();
            if eligible.is_empty() {
                continue;
            }
            for p in 0..meta.partition_count.max(0) as i32 {
                let m = eligible[cursor % eligible.len()];
                cursor += 1;
                let entry = result.entry(m.member_id.clone()).or_default();
                if let Some(a) = entry.iter_mut().find(|a| a.topic_name == *topic_name) {
                    a.partitions.push(p);
                } else {
                    entry.push(SharePartitionAssignment {
                        topic_id: meta.topic_id.clone(),
                        topic_name: meta.topic_name.clone(),
                        partitions: vec![p],
                    });
                }
            }
        }
        result
    }
}

pub struct ShareMemberSubscription {
    pub member_id: String,
    pub rack_id: String,
    pub topics: Vec<String>,
}

pub struct ShareTopicMetadata {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partition_count: isize,
}

pub struct ShareGroupSimpleAssignor {}

pub fn new_simple_assignor() -> Box<ShareGroupSimpleAssignor> {
    Box::new(ShareGroupSimpleAssignor {})
}
