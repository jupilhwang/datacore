// In-memory audit event logger.

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl AuditEventType {
    pub fn str(&self) -> String {
        match self {
            AuditEventType::authentication_success => "AUTHENTICATION_SUCCESS",
            AuditEventType::authentication_failure => "AUTHENTICATION_FAILURE",
            AuditEventType::authorization_success => "AUTHORIZATION_SUCCESS",
            AuditEventType::authorization_failure => "AUTHORIZATION_FAILURE",
            AuditEventType::topic_created => "TOPIC_CREATED",
            AuditEventType::topic_deleted => "TOPIC_DELETED",
            AuditEventType::group_joined => "GROUP_JOINED",
            AuditEventType::group_left => "GROUP_LEFT",
        }
        .to_string()
    }
}

impl AuditLogger {
    pub fn log_event(&mut self, event: AuditEvent) {
        if !self.enabled {
            return;
        }
        self.events.push(event);
        self.trim_buffer();
    }

    pub fn log_auth_success(&mut self, client_ip: String, principal: String, mechanism: String) {
        self.log_event(AuditEvent {
            timestamp: now_ms(),
            event_type: AuditEventType::authentication_success,
            client_ip,
            principal,
            resource_type: String::new(),
            resource_name: String::new(),
            operation: mechanism,
            authorized: true,
            error_message: String::new(),
        });
    }

    pub fn log_auth_failure(&mut self, client_ip: String, reason: String) {
        self.log_event(AuditEvent {
            timestamp: now_ms(),
            event_type: AuditEventType::authentication_failure,
            client_ip,
            principal: String::new(),
            resource_type: String::new(),
            resource_name: String::new(),
            operation: "AUTHENTICATE".to_string(),
            authorized: false,
            error_message: reason,
        });
    }

    pub fn log_authorization(
        &mut self,
        client_ip: String,
        principal: String,
        resource_type: String,
        resource_name: String,
        operation: String,
        authorized: bool,
    ) {
        self.log_event(AuditEvent {
            timestamp: now_ms(),
            event_type: if authorized {
                AuditEventType::authorization_success
            } else {
                AuditEventType::authorization_failure
            },
            client_ip,
            principal,
            resource_type,
            resource_name,
            operation,
            authorized,
            error_message: if authorized {
                String::new()
            } else {
                "authorization denied".to_string()
            },
        });
    }

    pub fn get_recent_events(&mut self, count: isize) -> Vec<AuditEvent> {
        if count <= 0 {
            return Vec::new();
        }
        let n = count as usize;
        let start = self.events.len().saturating_sub(n);
        self.events[start..].to_vec()
    }

    pub fn get_events_by_type(
        &mut self,
        event_type: AuditEventType,
        count: isize,
    ) -> Vec<AuditEvent> {
        if count <= 0 {
            return Vec::new();
        }
        let mut matched: Vec<AuditEvent> = self
            .events
            .iter()
            .filter(|e| e.event_type == event_type)
            .cloned()
            .collect();
        let n = count as usize;
        if matched.len() > n {
            matched = matched[matched.len() - n..].to_vec();
        }
        matched
    }

    pub fn clear_buffer(&mut self) {
        self.events.clear();
    }

    pub fn trim_buffer(&mut self) {
        if self.max_buffer_size <= 0 {
            self.events.clear();
            return;
        }
        let max = self.max_buffer_size as usize;
        if self.events.len() > max {
            let drain = self.events.len() - max;
            self.events.drain(0..drain);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditEventType {
    authentication_success,
    authentication_failure,
    authorization_success,
    authorization_failure,
    topic_created,
    topic_deleted,
    group_joined,
    group_left,
}

#[derive(Clone, Debug)]
pub struct AuditEvent {
    pub timestamp: i64,
    pub event_type: AuditEventType,
    pub client_ip: String,
    pub principal: String,
    pub resource_type: String,
    pub resource_name: String,
    pub operation: String,
    pub authorized: bool,
    pub error_message: String,
}

pub struct AuditLogger {
    pub enabled: bool,
    pub max_buffer_size: isize,
    pub events: Vec<AuditEvent>,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_audit_logger(enabled: bool) -> Box<AuditLogger> {
    new_audit_logger_with_buffer_size(enabled, 10000)
}

pub fn new_audit_logger_with_buffer_size(
    enabled: bool,
    max_buffer_size: isize,
) -> Box<AuditLogger> {
    Box::new(AuditLogger {
        enabled,
        max_buffer_size,
        events: Vec::new(),
        lock: std::sync::Mutex::new(()),
    })
}
