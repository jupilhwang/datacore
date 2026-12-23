// @generated from src/service/group/kip848_assignors.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl RangeAssignor {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn assign(
        &self,
        members: Vec<crate::service::group::MemberSubscription>,
        topics: std::collections::HashMap<String, crate::service::group::TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<crate::service::group::TopicPartition>>, String>
    {
        todo!()
    }
}

impl RoundRobinAssignor {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn assign(
        &self,
        members: Vec<crate::service::group::MemberSubscription>,
        topics: std::collections::HashMap<String, crate::service::group::TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<crate::service::group::TopicPartition>>, String>
    {
        todo!()
    }
}

impl StickyAssignor {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn assign(
        &self,
        members: Vec<crate::service::group::MemberSubscription>,
        topics: std::collections::HashMap<String, crate::service::group::TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<crate::service::group::TopicPartition>>, String>
    {
        todo!()
    }
}

impl CooperativeStickyAssignor {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn assign(
        &self,
        members: Vec<crate::service::group::MemberSubscription>,
        topics: std::collections::HashMap<String, crate::service::group::TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<crate::service::group::TopicPartition>>, String>
    {
        todo!()
    }
}

impl UniformAssignor {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn assign(
        &self,
        members: Vec<crate::service::group::MemberSubscription>,
        topics: std::collections::HashMap<String, crate::service::group::TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<crate::service::group::TopicPartition>>, String>
    {
        todo!()
    }
}

pub struct RangeAssignor {}

pub fn new_range_assignor() -> Box<RangeAssignor> {
    todo!()
}

pub struct RoundRobinAssignor {}

pub fn new_round_robin_assignor() -> Box<RoundRobinAssignor> {
    todo!()
}

pub struct StickyAssignor {}

pub fn new_sticky_assignor() -> Box<StickyAssignor> {
    todo!()
}

pub struct CooperativeStickyAssignor {
    pub inner: Box<StickyAssignor>,
}

pub fn new_cooperative_sticky_assignor() -> Box<CooperativeStickyAssignor> {
    todo!()
}

pub struct UniformAssignor {}

pub fn new_uniform_assignor() -> Box<UniformAssignor> {
    todo!()
}
