// Batch delete helpers for S3 objects.

use crate::infra::storage::plugins::s3::xml_escape;

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn build_delete_request(
        &mut self,
        url: String,
        chunk: Vec<String>,
    ) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({
            "url": url,
            "body": build_delete_objects_xml(chunk),
            "method": "POST",
        }))
    }
    pub fn parse_delete_response(&self, resp: serde_json::Value) -> Result<(), String> {
        if let Some(errs) = resp.get("errors").and_then(|x| x.as_array()) {
            if !errs.is_empty() {
                return Err(errs
                    .iter()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join("; "));
            }
        }
        Ok(())
    }
    pub fn delete_objects_batch(&mut self, keys: Vec<String>) -> Result<(), String> {
        for chunk in chunk_keys(keys, max_delete_batch_size as isize) {
            for key in chunk {
                self.delete_object(key)?;
            }
        }
        Ok(())
    }
}

pub const max_delete_batch_size: i64 = 1000;

pub fn build_delete_objects_xml(keys: Vec<String>) -> String {
    let mut xml = String::from("<Delete>");
    for key in keys {
        xml.push_str(&format!("<Object><Key>{}</Key></Object>", xml_escape(key)));
    }
    xml.push_str("</Delete>");
    xml
}

pub fn chunk_keys(keys: Vec<String>, chunk_size: isize) -> Vec<Vec<String>> {
    let size = chunk_size.max(1) as usize;
    keys.chunks(size).map(|c| c.to_vec()).collect()
}

pub fn extract_xml_tag_value(xml: String, tag: String) -> String {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    if let Some(start) = xml.find(&open) {
        let start = start + open.len();
        if let Some(end) = xml[start..].find(&close) {
            return xml[start..start + end].to_string();
        }
    }
    String::new()
}

pub fn parse_delete_objects_errors(body: String) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = body.as_str();
    while let Some(pos) = rest.find("<Error>") {
        rest = &rest[pos + "<Error>".len()..];
        let Some(end) = rest.find("</Error>") else {
            break;
        };
        let chunk = &rest[..end];
        let key = extract_xml_tag_value(chunk.to_string(), "Key".to_string());
        let msg = extract_xml_tag_value(chunk.to_string(), "Message".to_string());
        out.push(format!("{}: {}", key, msg));
        rest = &rest[end + "</Error>".len()..];
    }
    out
}
