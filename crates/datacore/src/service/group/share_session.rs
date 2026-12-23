// Share group session manager.

use crate::domain::{ShareSession, ShareSessionPartition};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn session_key(group_id: &str, member_id: &str) -> String {
    format!("{}:{}", group_id, member_id)
}

impl ShareSessionManager {
    pub fn get_or_create_session(
        &mut self,
        group_id: String,
        member_id: String,
    ) -> Box<ShareSession> {
        self.get_or_create_session_internal(group_id, member_id)
    }

    pub fn get_session(
        &mut self,
        group_id: String,
        member_id: String,
    ) -> Option<Box<ShareSession>> {
        self.sessions
            .get(&session_key(&group_id, &member_id))
            .cloned()
    }

    pub fn update_session(
        &mut self,
        group_id: String,
        member_id: String,
        epoch: i32,
        partitions_to_add: Vec<ShareSessionPartition>,
        partitions_to_remove: Vec<ShareSessionPartition>,
    ) -> Result<Box<ShareSession>, String> {
        let key = session_key(&group_id, &member_id);
        let Some(session) = self.sessions.get_mut(&key) else {
            return Err("session not found".to_string());
        };
        if session.session_epoch != epoch {
            return Err(format!(
                "session epoch mismatch: expected {}, got {}",
                session.session_epoch, epoch
            ));
        }
        for p in partitions_to_add {
            let exists = session
                .partitions
                .iter()
                .any(|x| x.topic_name == p.topic_name && x.partition == p.partition);
            if !exists {
                session.partitions.push(p);
            }
        }
        session.partitions.retain(|x| {
            !partitions_to_remove
                .iter()
                .any(|r| r.topic_name == x.topic_name && r.partition == x.partition)
        });
        session.session_epoch += 1;
        session.last_used = now_ms();
        Ok(session.clone())
    }

    pub fn close_session(&mut self, group_id: String, member_id: String) {
        if let Some(s) = self.sessions.get_mut(&session_key(&group_id, &member_id)) {
            s.partitions.clear();
            s.acquired_locks.clear();
            s.last_used = now_ms();
        }
    }

    pub fn delete_session(&mut self, group_id: String, member_id: String) {
        self.sessions.remove(&session_key(&group_id, &member_id));
    }

    pub fn delete_sessions_for_group(&mut self, group_id: String) {
        let prefix = format!("{}:", group_id);
        self.sessions.retain(|k, _| !k.starts_with(&prefix));
    }

    pub fn expire_sessions(&mut self, timeout_ms: i64) -> Vec<String> {
        let now = now_ms();
        let expired: Vec<String> = self
            .sessions
            .iter()
            .filter(|(_, s)| now - s.last_used > timeout_ms)
            .map(|(k, _)| k.clone())
            .collect();
        for k in &expired {
            self.sessions.remove(k);
        }
        expired
    }

    pub fn get_or_create_session_internal(
        &mut self,
        group_id: String,
        member_id: String,
    ) -> Box<ShareSession> {
        let key = session_key(&group_id, &member_id);
        if !self.sessions.contains_key(&key) {
            let now = now_ms();
            self.sessions.insert(
                key.clone(),
                Box::new(ShareSession {
                    group_id: group_id.clone(),
                    member_id: member_id.clone(),
                    session_epoch: 0,
                    partitions: Vec::new(),
                    acquired_locks: HashMap::new(),
                    created_at: now,
                    last_used: now,
                }),
            );
        }
        if let Some(s) = self.sessions.get_mut(&key) {
            s.last_used = now_ms();
        }
        self.sessions.get(&key).cloned().unwrap_or_else(|| {
            Box::new(ShareSession {
                group_id,
                member_id,
                session_epoch: 0,
                partitions: Vec::new(),
                acquired_locks: HashMap::new(),
                created_at: now_ms(),
                last_used: now_ms(),
            })
        })
    }
}

pub struct ShareSessionManager {
    pub sessions: HashMap<String, Box<ShareSession>>,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_share_session_manager() -> Box<ShareSessionManager> {
    Box::new(ShareSessionManager {
        sessions: HashMap::new(),
        lock: std::sync::RwLock::new(()),
    })
}
