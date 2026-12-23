// S3StorageAdapter helpers for Iceberg writing.

use crate::infra::storage::plugins::s3::{IcebergConfig, IcebergWriter};

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    fn iceberg_writer_key(topic: &str, partition: isize) -> String {
        format!("{}:{}", topic, partition)
    }
    pub fn is_iceberg_enabled(&self) -> bool {
        self.iceberg.config.enabled
    }
    pub fn get_or_create_iceberg_writer(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<Box<IcebergWriter>, String> {
        let key = Self::iceberg_writer_key(&topic, partition);
        if let Some(writer) = self.iceberg.writers.remove(&key) {
            return Ok(writer);
        }
        let adapter = crate::infra::storage::plugins::s3::new_s3_adapter(self.config.clone())?;
        let location = format!("s3://{}/{}/{}", self.config.bucket_name, topic, partition);
        crate::infra::storage::plugins::s3::new_iceberg_writer(
            adapter,
            self.iceberg.config.clone(),
            location,
        )
    }
    pub fn append_to_iceberg(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        start_offset: i64,
    ) -> Result<(), String> {
        let key = Self::iceberg_writer_key(&topic, partition);
        let mut writer = self.get_or_create_iceberg_writer(topic.clone(), partition)?;
        writer.append_records(topic.clone(), partition, records, start_offset)?;
        if writer.should_flush() {
            let _ = writer.flush_all_partitions(topic, partition)?;
        }
        self.iceberg.writers.insert(key, writer);
        Ok(())
    }
    pub fn get_iceberg_writer(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Option<Box<IcebergWriter>> {
        let key = Self::iceberg_writer_key(&topic, partition);
        self.iceberg.writers.remove(&key)
    }
    pub fn list_iceberg_snapshots(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<Vec<crate::service::port::IcebergSnapshot>, String> {
        let key = Self::iceberg_writer_key(&topic, partition);
        Ok(self
            .iceberg
            .writers
            .get(&key)
            .map(|w| w.list_snapshots())
            .unwrap_or_default())
    }
    pub fn time_travel_iceberg(
        &mut self,
        topic: String,
        partition: isize,
        snapshot_id: i64,
    ) -> bool {
        let key = Self::iceberg_writer_key(&topic, partition);
        if let Some(mut writer) = self.iceberg.writers.remove(&key) {
            let ok = writer.time_travel(snapshot_id);
            self.iceberg.writers.insert(key, writer);
            ok
        } else {
            false
        }
    }
}

pub fn is_iceberg_enabled_with_config(config: IcebergConfig) -> bool {
    config.enabled
}
