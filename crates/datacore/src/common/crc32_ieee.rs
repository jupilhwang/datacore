// CRC32-IEEE checksum implementation using polynomial 0xedb88320.

pub fn init_crc32_ieee_table() -> Vec<u32> {
    let mut table = vec![0u32; 256];
    for i in 0..256u32 {
        let mut crc = i;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xedb88320;
            } else {
                crc >>= 1;
            }
        }
        table[i as usize] = crc;
    }
    table
}

pub fn crc32_ieee(data: Vec<u8>) -> u32 {
    crc32_ieee_update(0, data)
}

pub fn crc32_ieee_update(crc: u32, data: Vec<u8>) -> u32 {
    let table = init_crc32_ieee_table();
    let mut result = crc ^ 0xffffffff;
    for b in data {
        let idx = ((result ^ (b as u32)) & 0xff) as usize;
        result = (result >> 8) ^ table[idx];
    }
    result ^ 0xffffffff
}
