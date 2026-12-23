// REST topic management endpoints.

use serde_json::{json, Value};

impl crate::interface::rest::RestServer {
    pub fn handle_topics_api(
        &mut self,
        method: String,
        path: String,
        _query: std::collections::HashMap<String, String>,
        _headers: std::collections::HashMap<String, String>,
        body: String,
        conn: std::net::TcpStream,
    ) {
        let stripped = path
            .trim_start_matches("/api/topics")
            .trim_start_matches("/topics")
            .trim_matches('/')
            .to_string();
        let parts: Vec<&str> = stripped.split('/').filter(|s| !s.is_empty()).collect();
        if parts.is_empty() {
            match method.as_str() {
                "GET" => self.list_topics(conn),
                "POST" => self.create_topic(body, conn),
                _ => self.send_error(conn, 405, 405, "method not allowed".to_string()),
            }
            return;
        }
        let name = parts[0].to_string();
        match method.as_str() {
            "GET" => self.get_topic(name, conn),
            "DELETE" => self.delete_topic(name, conn),
            _ => self.send_error(conn, 405, 405, "method not allowed".to_string()),
        }
    }

    pub fn list_topics(&mut self, conn: std::net::TcpStream) {
        match self.storage.list_topics() {
            Ok(topics) => {
                let response = TopicsListResponse {
                    topics: topics
                        .into_iter()
                        .map(|t| TopicResponse {
                            name: t.name,
                            partitions: t.partition_count,
                        })
                        .collect(),
                };
                let body = json!({
                    "topics": response.topics.iter().map(|t| json!({"name": t.name, "partitions": t.partitions})).collect::<Vec<_>>()
                })
                .to_string();
                self.send_json(conn, 200, body);
            }
            Err(e) => self.send_error(conn, 500, 500, e),
        }
    }

    pub fn get_topic(&mut self, name: String, conn: std::net::TcpStream) {
        match self.storage.get_topic(name) {
            Ok(t) => {
                let response = TopicResponse {
                    name: t.name,
                    partitions: t.partition_count,
                };
                let body =
                    json!({"name": response.name, "partitions": response.partitions}).to_string();
                self.send_json(conn, 200, body);
            }
            Err(e) => self.send_error(conn, 404, 404, e),
        }
    }

    pub fn create_topic(&mut self, body: String, conn: std::net::TcpStream) {
        let v: Value = match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => {
                self.send_error(conn, 400, 400, format!("invalid JSON: {}", e));
                return;
            }
        };
        let name = v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        if !is_valid_topic_name(name.clone()) {
            self.send_error(conn, 400, 400, "invalid topic name".to_string());
            return;
        }
        let partitions = v.get("partitions").and_then(|x| x.as_i64()).unwrap_or(1) as isize;
        if partitions <= 0 {
            self.send_error(conn, 400, 400, "partitions must be positive".to_string());
            return;
        }
        let config = crate::domain::TopicConfig {
            retention_ms: 604800000,
            retention_bytes: -1,
            segment_bytes: 1073741824,
            cleanup_policy: "delete".to_string(),
            min_insync_replicas: 1,
            max_message_bytes: 1048576,
            compression_type: "none".to_string(),
        };
        match self.storage.create_topic(name.clone(), partitions, config) {
            Ok(t) => {
                let response = TopicResponse {
                    name: t.name,
                    partitions: t.partition_count,
                };
                self.send_json(
                    conn,
                    201,
                    json!({"name": response.name, "partitions": response.partitions}).to_string(),
                );
            }
            Err(e) => self.send_error(conn, 409, 409, e),
        }
    }

    pub fn delete_topic(&mut self, name: String, conn: std::net::TcpStream) {
        match self.storage.delete_topic(name) {
            Ok(()) => self.send_json(conn, 204, String::new()),
            Err(e) => self.send_error(conn, 404, 404, e),
        }
    }
}

pub struct TopicResponse {
    pub name: String,
    pub partitions: isize,
}

pub struct TopicsListResponse {
    pub topics: Vec<TopicResponse>,
}

pub struct CreateTopicRequest {
    pub name: String,
    pub partitions: isize,
}

pub fn is_valid_topic_name(name: String) -> bool {
    if name.is_empty() || name.len() > 249 || name == "." || name == ".." {
        return false;
    }
    name.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
}
