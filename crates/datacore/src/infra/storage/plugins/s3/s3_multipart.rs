// Multipart upload helpers for S3.

use crate::infra::storage::plugins::s3::xml_escape;

fn now_ms_mp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn create_multipart_upload(&mut self, key: String) -> Result<String, String> {
        Ok(format!("upload-{}-{}", key.replace('/', "_"), now_ms_mp()))
    }
    pub fn upload_part_copy(
        &mut self,
        dest_key: String,
        upload_id: String,
        part_number: isize,
        source_key: String,
        byte_range: String,
    ) -> Result<String, String> {
        let (data, _) = self.get_object(source_key, 0, -1)?;
        let sliced = if let Some(rest) = byte_range.strip_prefix("bytes=") {
            let parts: Vec<&str> = rest.split('-').collect();
            let start = parts
                .first()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            let end = parts
                .get(1)
                .and_then(|s| s.parse::<usize>().ok())
                .map(|e| (e + 1).min(data.len()))
                .unwrap_or(data.len());
            if start <= end && end <= data.len() {
                data[start..end].to_vec()
            } else {
                data
            }
        } else {
            data
        };
        let part_key = format!("__multipart/{}/{}/{}", upload_id, dest_key, part_number);
        self.put_object(part_key.clone(), sliced)?;
        Ok(self
            .object_etags
            .get(&part_key)
            .cloned()
            .unwrap_or_default())
    }
    pub fn complete_multipart_upload(
        &mut self,
        key: String,
        upload_id: String,
        parts: Vec<MultipartPart>,
    ) -> Result<(), String> {
        let mut combined = Vec::new();
        let mut sorted = parts;
        sorted.sort_by_key(|p| p.part_number);
        for p in &sorted {
            let part_key = format!("__multipart/{}/{}/{}", upload_id, key, p.part_number);
            let (data, _) = self.get_object(part_key.clone(), 0, -1)?;
            combined.extend_from_slice(&data);
            let _ = self.delete_object(part_key);
        }
        self.put_object(key, combined)
    }
    pub fn abort_multipart_upload(&mut self, key: String, upload_id: String) -> Result<(), String> {
        let prefix = format!("__multipart/{}/{}/", upload_id, key);
        self.delete_objects_with_prefix(prefix)
    }
    pub fn multipart_copy_segments(
        &mut self,
        dest_key: String,
        segments: Vec<crate::infra::storage::plugins::s3::LogSegment>,
    ) -> Result<(), String> {
        let upload_id = self.create_multipart_upload(dest_key.clone())?;
        let mut parts = Vec::new();
        for (i, seg) in segments.iter().enumerate() {
            let etag = self.upload_part_copy(
                dest_key.clone(),
                upload_id.clone(),
                i as isize + 1,
                seg.key.clone(),
                String::new(),
            )?;
            parts.push(MultipartPart {
                part_number: i as isize + 1,
                etag,
            });
        }
        self.complete_multipart_upload(dest_key, upload_id, parts)
    }
}

pub const multipart_min_part_size: i64 = 5242880;
pub const max_single_copy_size: &'static str = "";
pub const max_multipart_parts: i64 = 10000;

pub struct MultipartPart {
    pub part_number: isize,
    pub etag: String,
}

pub fn build_complete_multipart_xml(parts: Vec<MultipartPart>) -> String {
    let mut xml = String::from("<CompleteMultipartUpload>");
    let mut sorted = parts;
    sorted.sort_by_key(|p| p.part_number);
    for p in sorted {
        xml.push_str(&format!(
            "<Part><PartNumber>{}</PartNumber><ETag>\"{}\"</ETag></Part>",
            p.part_number,
            xml_escape(p.etag)
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

pub fn parse_upload_id_from_xml(body: String) -> Result<String, String> {
    extract_tag_mp(&body, "UploadId").ok_or_else(|| "UploadId not found".to_string())
}

pub fn parse_copy_part_etag_from_xml(body: String) -> Result<String, String> {
    extract_tag_mp(&body, "ETag")
        .map(|s| s.trim_matches('"').to_string())
        .ok_or_else(|| "ETag not found".to_string())
}

fn extract_tag_mp(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}
