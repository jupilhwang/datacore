// CRC32-C (Castagnoli) checksum implementation using polynomial 0x82f63b78.

pub fn init_crc32c_table() -> Vec<u32> {
    let mut table = vec![0u32; 256];
    for i in 0..256u32 {
        let mut crc = i;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82f63b78;
            } else {
                crc >>= 1;
            }
        }
        table[i as usize] = crc;
    }
    table
}

pub fn crc32c(data: Vec<u8>) -> u32 {
    if data.is_empty() {
        return 0;
    }
    let table = init_crc32c_table();
    let mut crc = 0xffffffffu32;
    for b in data {
        let idx = ((crc ^ (b as u32)) & 0xff) as usize;
        crc = (crc >> 8) ^ table[idx];
    }
    crc ^ 0xffffffff
}
