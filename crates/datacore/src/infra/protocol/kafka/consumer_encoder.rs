// Consumer group protocol response encoders.

use crate::infra::protocol::kafka::codec::new_writer;
use crate::infra::protocol::kafka::{
    BinaryWriter, ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatResponse, HeartbeatResponse,
    JoinGroupResponse, LeaveGroupResponse, SyncGroupResponse,
};

fn write_array_len(w: &mut BinaryWriter, len: isize, flexible: bool) {
    if flexible {
        w.write_compact_array_len(len);
    } else {
        w.write_array_len(len);
    }
}

fn write_str(w: &mut BinaryWriter, s: String, flexible: bool) {
    if flexible {
        w.write_compact_string(s);
    } else {
        w.write_string(s);
    }
}

fn write_nullable_str(w: &mut BinaryWriter, s: Option<String>, flexible: bool) {
    if flexible {
        w.write_compact_nullable_string(s);
    } else {
        w.write_nullable_string(s);
    }
}

fn write_bytes(w: &mut BinaryWriter, b: Vec<u8>, flexible: bool) {
    if flexible {
        w.write_compact_bytes(b);
    } else {
        w.write_bytes(b);
    }
}

fn write_tagged(w: &mut BinaryWriter, flexible: bool) {
    if flexible {
        w.write_tagged_fields();
    }
}

impl JoinGroupResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 6;
        let mut w = new_writer();
        if version >= 2 {
            w.write_i32(self.throttle_time_ms);
        }
        w.write_i16(self.error_code);
        w.write_i32(self.generation_id);
        if version >= 7 {
            write_nullable_str(&mut w, self.protocol_type.clone(), flexible);
            write_nullable_str(&mut w, self.protocol_name.clone(), flexible);
        } else {
            write_str(
                &mut w,
                self.protocol_type.clone().unwrap_or_default(),
                flexible,
            );
            write_str(
                &mut w,
                self.protocol_name.clone().unwrap_or_default(),
                flexible,
            );
        }
        write_str(&mut w, self.leader.clone(), flexible);
        if version >= 9 {
            w.write_i8(if self.skip_assignment { 1 } else { 0 });
        }
        write_str(&mut w, self.member_id.clone(), flexible);
        write_array_len(&mut w, self.members.len() as isize, flexible);
        for m in &self.members {
            write_str(&mut w, m.member_id.clone(), flexible);
            if version >= 5 {
                write_nullable_str(&mut w, m.group_instance_id.clone(), flexible);
            }
            write_bytes(&mut w, m.metadata.clone(), flexible);
            write_tagged(&mut w, flexible);
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl SyncGroupResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 4;
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        w.write_i16(self.error_code);
        if version >= 5 {
            write_nullable_str(&mut w, self.protocol_type.clone(), flexible);
            write_nullable_str(&mut w, self.protocol_name.clone(), flexible);
        }
        write_bytes(&mut w, self.assignment.clone(), flexible);
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl HeartbeatResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 4;
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        w.write_i16(self.error_code);
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl LeaveGroupResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 4;
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        w.write_i16(self.error_code);
        if version >= 3 {
            write_array_len(&mut w, self.members.len() as isize, flexible);
            for m in &self.members {
                write_str(&mut w, m.member_id.clone(), flexible);
                write_nullable_str(&mut w, m.group_instance_id.clone(), flexible);
                w.write_i16(m.error_code);
                write_tagged(&mut w, flexible);
            }
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl ConsumerGroupHeartbeatResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        write_nullable_str(&mut w, self.error_message.clone(), flexible);
        write_nullable_str(&mut w, self.member_id.clone(), flexible);
        w.write_i32(self.member_epoch);
        w.write_i32(self.heartbeat_interval_ms);
        match &self.assignment {
            Some(a) => {
                w.write_i8(1);
                write_array_len(&mut w, a.topic_partitions.len() as isize, flexible);
                for tp in &a.topic_partitions {
                    w.write_uuid(topic_id_bytes(tp.topic_id.clone()));
                    write_array_len(&mut w, tp.partitions.len() as isize, flexible);
                    for p in &tp.partitions {
                        w.write_i32(*p);
                    }
                    write_tagged(&mut w, flexible);
                }
            }
            None => w.write_i8(0),
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl ConsumerGroupDescribeResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        write_array_len(&mut w, self.groups.len() as isize, flexible);
        for g in &self.groups {
            w.write_i16(g.error_code);
            write_nullable_str(&mut w, g.error_message.clone(), flexible);
            write_str(&mut w, g.group_id.clone(), flexible);
            write_str(&mut w, g.group_state.clone(), flexible);
            w.write_i32(g.group_epoch);
            w.write_i32(g.assignment_epoch);
            write_str(&mut w, g.assignor_name.clone(), flexible);
            write_array_len(&mut w, g.members.len() as isize, flexible);
            for m in &g.members {
                write_str(&mut w, m.member_id.clone(), flexible);
                write_nullable_str(&mut w, m.instance_id.clone(), flexible);
                write_nullable_str(&mut w, m.rack_id.clone(), flexible);
                w.write_i32(m.member_epoch);
                write_str(&mut w, m.client_id.clone(), flexible);
                write_str(&mut w, m.client_host.clone(), flexible);
                write_array_len(&mut w, m.subscribed_topic_ids.len() as isize, flexible);
                for tid in &m.subscribed_topic_ids {
                    w.write_uuid(tid.clone());
                }
                match &m.assignment {
                    Some(a) => {
                        w.write_i8(1);
                        write_array_len(&mut w, a.topic_partitions.len() as isize, flexible);
                        for tp in &a.topic_partitions {
                            w.write_uuid(tp.topic_id.clone());
                            write_array_len(&mut w, tp.partitions.len() as isize, flexible);
                            for p in &tp.partitions {
                                w.write_i32(*p);
                            }
                            write_tagged(&mut w, flexible);
                        }
                    }
                    None => w.write_i8(0),
                }
                write_tagged(&mut w, flexible);
            }
            w.write_i32(g.authorized_operations);
            write_tagged(&mut w, flexible);
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

fn topic_id_bytes(id: Vec<u8>) -> Vec<u8> {
    id
}
