// Share group state protocol response encoders.

use crate::infra::protocol::kafka::codec::new_writer;
use crate::infra::protocol::kafka::{
    BinaryWriter, DeleteShareGroupStateResponse, InitializeShareGroupStateResponse,
    ReadShareGroupStateResponse, WriteShareGroupStateResponse,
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

impl InitializeShareGroupStateResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        warr(&mut w, self.results.len() as isize, flexible);
        for r in &self.results {
            w.write_i32(r.partition);
            w.write_i16(r.error_code);
            wstr(&mut w, r.error_message.clone(), flexible);
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}

impl ReadShareGroupStateResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        warr(&mut w, self.results.len() as isize, flexible);
        for tr in &self.results {
            w.write_uuid(tr.topic_id.clone());
            warr(&mut w, tr.partitions.len() as isize, flexible);
            for pr in &tr.partitions {
                w.write_i32(pr.partition);
                w.write_i32(pr.state_epoch);
                w.write_i64(pr.start_offset);
                warr(&mut w, pr.state_batches.len() as isize, flexible);
                for b in &pr.state_batches {
                    w.write_i64(b.first_offset);
                    w.write_i64(b.last_offset);
                    w.write_i8(b.delivery_state);
                    w.write_i16(b.delivery_count);
                    wtag(&mut w, flexible);
                }
                w.write_i16(pr.error_code);
                wstr(&mut w, pr.error_message.clone(), flexible);
                wtag(&mut w, flexible);
            }
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}

impl WriteShareGroupStateResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        warr(&mut w, self.results.len() as isize, flexible);
        for r in &self.results {
            w.write_i32(r.partition);
            w.write_i16(r.error_code);
            wstr(&mut w, r.error_message.clone(), flexible);
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}

impl DeleteShareGroupStateResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 0;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        warr(&mut w, self.results.len() as isize, flexible);
        for r in &self.results {
            w.write_i32(r.partition);
            w.write_i16(r.error_code);
            wstr(&mut w, r.error_message.clone(), flexible);
            wtag(&mut w, flexible);
        }
        wtag(&mut w, flexible);
        w.bytes()
    }
}
