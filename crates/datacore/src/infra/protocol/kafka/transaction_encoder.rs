// Transaction protocol response encoders.

use crate::infra::protocol::kafka::codec::new_writer;
use crate::infra::protocol::kafka::{
    AddOffsetsToTxnResponse, AddPartitionsToTxnResponse, BinaryWriter, EndTxnResponse,
    InitProducerIdResponse, TxnOffsetCommitResponse, WriteTxnMarkersResponse,
};

fn write_str(w: &mut BinaryWriter, s: String, flexible: bool) {
    if flexible {
        w.write_compact_string(s);
    } else {
        w.write_string(s);
    }
}
fn write_array_len(w: &mut BinaryWriter, len: isize, flexible: bool) {
    if flexible {
        w.write_compact_array_len(len);
    } else {
        w.write_array_len(len);
    }
}
fn write_tagged(w: &mut BinaryWriter, flexible: bool) {
    if flexible {
        w.write_tagged_fields();
    }
}

impl InitProducerIdResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 2;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        w.write_i64(self.producer_id);
        w.write_i16(self.producer_epoch);
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl AddPartitionsToTxnResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 3;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        write_array_len(&mut w, self.results.len() as isize, flexible);
        for r in &self.results {
            write_str(&mut w, r.name.clone(), flexible);
            write_array_len(&mut w, r.partitions.len() as isize, flexible);
            for p in &r.partitions {
                w.write_i32(p.partition_index);
                w.write_i16(p.error_code);
                write_tagged(&mut w, flexible);
            }
            write_tagged(&mut w, flexible);
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl AddOffsetsToTxnResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 3;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl EndTxnResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 3;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl WriteTxnMarkersResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 1;
        let mut w = new_writer();
        write_array_len(&mut w, self.markers.len() as isize, flexible);
        for m in &self.markers {
            w.write_i64(m.producer_id);
            write_array_len(&mut w, m.topics.len() as isize, flexible);
            for t in &m.topics {
                write_str(&mut w, t.name.clone(), flexible);
                write_array_len(&mut w, t.partitions.len() as isize, flexible);
                for p in &t.partitions {
                    w.write_i32(p.partition_index);
                    w.write_i16(p.error_code);
                    write_tagged(&mut w, flexible);
                }
                write_tagged(&mut w, flexible);
            }
            write_tagged(&mut w, flexible);
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}

impl TxnOffsetCommitResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 3;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        write_array_len(&mut w, self.topics.len() as isize, flexible);
        for t in &self.topics {
            write_str(&mut w, t.name.clone(), flexible);
            write_array_len(&mut w, t.partitions.len() as isize, flexible);
            for p in &t.partitions {
                w.write_i32(p.partition_index);
                w.write_i16(p.error_code);
                write_tagged(&mut w, flexible);
            }
            write_tagged(&mut w, flexible);
        }
        write_tagged(&mut w, flexible);
        w.bytes()
    }
}
