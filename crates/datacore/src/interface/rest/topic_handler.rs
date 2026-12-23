// DataCore Rust implementation.

impl crate::interface::rest::RestServer {
    pub fn handle_topics_api(
        &mut self,
        method: String,
        path: String,
        query: std::collections::HashMap<String, String>,
        headers: std::collections::HashMap<String, String>,
        body: String,
        conn: std::net::TcpStream,
    ) {
        todo!()
    }
    pub fn list_topics(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn get_topic(&mut self, name: String, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn create_topic(&mut self, body: String, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn delete_topic(&mut self, name: String, conn: std::net::TcpStream) {
        todo!()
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
    todo!()
}
