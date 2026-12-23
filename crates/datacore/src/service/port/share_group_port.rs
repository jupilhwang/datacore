// @generated from src/service/port/share_group_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct ShareGroupHeartbeatRequest {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub rack_id: String,
    pub subscribed_topic_names: Vec<String>,
}

pub struct ShareGroupHeartbeatResponse {
    pub error_code: i16,
    pub error_message: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval: i32,
    pub assignment: Vec<crate::domain::SharePartitionAssignment>,
    pub should_compute_assignment: bool,
}

pub trait ShareGroupCoordinatorPort {
    fn heartbeat(&mut self, req: ShareGroupHeartbeatRequest) -> ShareGroupHeartbeatResponse
    where
        Self: Sized;
    fn acquire_records(
        &mut self,
        group_id: String,
        member_id: String,
        topic_name: String,
        partition: i32,
        max_records: isize,
    ) -> Vec<crate::domain::AcquiredRecordInfo>
    where
        Self: Sized;
    fn acknowledge_records(
        &mut self,
        group_id: String,
        member_id: String,
        batch: crate::domain::AcknowledgementBatch,
    ) -> crate::domain::ShareAcknowledgeResult
    where
        Self: Sized;
    fn update_session(
        &mut self,
        group_id: String,
        member_id: String,
        epoch: i32,
        partitions_to_add: Vec<crate::domain::ShareSessionPartition>,
        partitions_to_remove: Vec<crate::domain::ShareSessionPartition>,
    ) -> Result<Box<crate::domain::ShareSession>, String>
    where
        Self: Sized;
    fn get_or_create_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Box<crate::domain::SharePartition>
    where
        Self: Sized;
}
