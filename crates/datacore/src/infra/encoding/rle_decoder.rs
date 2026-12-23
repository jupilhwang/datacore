// Parquet RLE / bit-packed hybrid decoder.

pub fn read_varint(data: Vec<u8>, pos: isize) -> (u64, isize) {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    let mut p = pos.max(0) as usize;
    while p < data.len() && shift < 64 {
        let b = data[p];
        p += 1;
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    (result, p as isize)
}

pub fn bits_required(max_value: isize) -> isize {
    if max_value <= 0 {
        0
    } else {
        (usize::BITS - (max_value as usize).leading_zeros()) as isize
    }
}

pub fn decode_rle_definition_levels(
    data: Vec<u8>,
    max_def_level: isize,
) -> Result<Vec<i32>, String> {
    let bit_width = bits_required(max_def_level);
    if bit_width == 0 {
        return Ok(Vec::new());
    }
    decode_rle_bit_packed(data, bit_width, isize::MAX)
}

pub fn decode_rle_bit_packed(
    data: Vec<u8>,
    bit_width: isize,
    num_values: isize,
) -> Result<Vec<i32>, String> {
    if bit_width <= 0 || bit_width > 32 {
        return Ok(Vec::new());
    }
    let byte_width = ((bit_width + 7) / 8) as usize;
    let mut out: Vec<i32> = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() && (num_values == isize::MAX || out.len() < num_values as usize) {
        let (header, next) = read_varint(data.clone(), pos as isize);
        pos = next as usize;
        if header == 0 {
            break;
        }
        if header & 1 == 0 {
            let count = (header >> 1) as usize;
            if pos + byte_width > data.len() {
                break;
            }
            let mut val: u32 = 0;
            for i in 0..byte_width {
                val |= (data[pos + i] as u32) << (8 * i);
            }
            pos += byte_width;
            for _ in 0..count {
                if num_values != isize::MAX && out.len() >= num_values as usize {
                    break;
                }
                out.push(val as i32);
            }
        } else {
            let groups = (header >> 1) as usize;
            let total = groups * 8;
            let total_bits = total * bit_width as usize;
            let total_bytes = (total_bits + 7) / 8;
            if pos + total_bytes > data.len() {
                break;
            }
            let slice = &data[pos..pos + total_bytes];
            let mut bit_pos = 0usize;
            for _ in 0..total {
                if num_values != isize::MAX && out.len() >= num_values as usize {
                    break;
                }
                let mut val: u32 = 0;
                for b in 0..bit_width as usize {
                    let byte_idx = (bit_pos + b) / 8;
                    let bit_idx = (bit_pos + b) % 8;
                    if byte_idx < slice.len() && (slice[byte_idx] >> bit_idx) & 1 != 0 {
                        val |= 1 << b;
                    }
                }
                out.push(val as i32);
                bit_pos += bit_width as usize;
            }
            pos += total_bytes;
        }
    }
    Ok(out)
}

pub fn decode_rle_block(data: Vec<u8>, max_def_level: isize) -> Vec<i32> {
    decode_rle_definition_levels(data, max_def_level).unwrap_or_default()
}

pub fn decode_bit_packed_values(data: Vec<u8>, bit_width: isize, num_values: isize) -> Vec<i32> {
    if bit_width <= 0 || num_values <= 0 {
        return Vec::new();
    }
    let mut out = Vec::new();
    let total_bits = num_values as usize * bit_width as usize;
    let total_bytes = (total_bits + 7) / 8;
    let limit = total_bytes.min(data.len());
    let mut bit_pos = 0usize;
    for _ in 0..num_values {
        let mut val: u32 = 0;
        for b in 0..bit_width as usize {
            let byte_idx = (bit_pos + b) / 8;
            let bit_idx = (bit_pos + b) % 8;
            if byte_idx < limit && (data[byte_idx] >> bit_idx) & 1 != 0 {
                val |= 1 << b;
            }
        }
        out.push(val as i32);
        bit_pos += bit_width as usize;
    }
    out
}
