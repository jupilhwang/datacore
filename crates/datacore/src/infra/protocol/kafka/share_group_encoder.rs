// Share group protocol response encoders.

use crate::infra::protocol::kafka::codec::new_writer;
use crate::infra::protocol::kafka::{
    BinaryWriter, ShareAcknowledgeResponse, ShareFetchResponse, ShareGroupHeartbeatResponse,
};

fn wstr(w: &mut BinaryWriter, s: String, flexible: bool) {
    if flexible {
        w.write_compact_string(s);
    } else {
        w.write_string(s);
    }
}
fn warr(w: &mut BinaryWriter, len: isize, flexible: bool) {
    if flexible {
        w.write_compact_array_len(len);
    } else {
        w.write_array_len(len);
    }
}
fn wtag(w: &mut BinaryWriter, flexible: bool) {
    if flexible {
        w.write_tagged_fields();
    }
}

impl ShareGroupHeartbeatResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        wstr(&mut w, self.error_message.clone(), flexible);
        wstr(&mut w, self.member_id.clone(), flexible);
        w.write_i32(self.member_epoch);
        w.write_i32(self.heartbeat_interval_ms);
        match &self.assignment {
            Some(a) => {
                w.write_i8(1);
                warr(&mut w, a.topic_partitions.len() as isize, flexible);
                for tp in &a.topic_partitions {
                    w.write_uuid(tp.topic_id.clone());
                    warr(&mut w, tp.partitions.len() as isize, flexible);
                    for p in &tp.partitions {
                        w.write_i32(*p);
                    }
                    wtag(&mut w, flexible);
                }
            }
            None => w.write_i8(0),
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}

impl ShareFetchResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        wstr(&mut w, self.error_message.clone(), flexible);
        w.write_i32(self.acquisition_lock_timeout_ms);
        warr(&mut w, self.responses.len() as isize, flexible);
        for tr in &self.responses {
            w.write_uuid(tr.topic_id.clone());
            warr(&mut w, tr.partitions.len() as isize, flexible);
            for pr in &tr.partitions {
                w.write_i32(pr.partition_index);
                w.write_i16(pr.error_code);
                wstr(&mut w, pr.error_message.clone(), flexible);
                w.write_i16(pr.acknowledge_error_code);
                wstr(&mut w, pr.acknowledge_error_message.clone(), flexible);
                w.write_i32(pr.current_leader.leader_id);
                w.write_i32(pr.current_leader.leader_epoch);
                if flexible {
                    w.write_compact_bytes(pr.records.clone());
                } else {
                    w.write_bytes(pr.records.clone());
                }
                warr(&mut w, pr.acquired_records.len() as isize, flexible);
                for a in &pr.acquired_records {
                    w.write_i64(a.first_offset);
                    w.write_i64(a.last_offset);
                    w.write_i16(a.delivery_count);
                    wtag(&mut w, flexible);
                }
                wtag(&mut w, flexible);
            }
            wtag(&mut w, flexible);
        }
        warr(&mut w, self.node_endpoints.len() as isize, flexible);
        for n in &self.node_endpoints {
            w.write_i32(n.node_id);
            wstr(&mut w, n.host.clone(), flexible);
            w.write_i32(n.port);
            wstr(&mut w, n.rack.clone(), flexible);
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}

impl ShareAcknowledgeResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        wstr(&mut w, self.error_message.clone(), flexible);
        warr(&mut w, self.responses.len() as isize, flexible);
        for tr in &self.responses {
            w.write_uuid(tr.topic_id.clone());
            warr(&mut w, tr.partitions.len() as isize, flexible);
            for pr in &tr.partitions {
                w.write_i32(pr.partition_index);
                w.write_i16(pr.error_code);
                wstr(&mut w, pr.error_message.clone(), flexible);
                w.write_i32(pr.current_leader.leader_id);
                w.write_i32(pr.current_leader.leader_epoch);
                wtag(&mut w, flexible);
            }
            wtag(&mut w, flexible);
        }
        warr(&mut w, self.node_endpoints.len() as isize, flexible);
        for n in &self.node_endpoints {
            w.write_i32(n.node_id);
            wstr(&mut w, n.host.clone(), flexible);
            w.write_i32(n.port);
            wstr(&mut w, n.rack.clone(), flexible);
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}
