// Common module - UUID v4 generation.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static UUID_COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn generate_uuid_v4() -> Vec<u8> {
    let counter = UUID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut uuid = [0u8; 16];
    let mut x = nanos ^ counter.wrapping_mul(0x9e3779b97f4a7c15);
    for b in uuid.iter_mut() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    uuid.to_vec()
}
