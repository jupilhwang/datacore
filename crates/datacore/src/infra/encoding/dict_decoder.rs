// Dictionary decoding helpers.

pub fn apply_int32_dictionary(dict_values: Vec<i32>, indices: Vec<i32>) -> Vec<i32> {
    apply_int32_dictionary_safe(dict_values, indices).unwrap_or_default()
}

pub fn apply_int64_dictionary(dict_values: Vec<i64>, indices: Vec<i32>) -> Vec<i64> {
    apply_int64_dictionary_safe(dict_values, indices).unwrap_or_default()
}

pub fn apply_byte_array_dictionary(dict_values: Vec<Vec<u8>>, indices: Vec<i32>) -> Vec<Vec<u8>> {
    apply_byte_array_dictionary_safe(dict_values, indices).unwrap_or_default()
}

pub fn apply_int32_dictionary_safe(
    dict_values: Vec<i32>,
    indices: Vec<i32>,
) -> Result<Vec<i32>, String> {
    let mut out = Vec::with_capacity(indices.len());
    for idx in indices {
        if idx < 0 || idx as usize >= dict_values.len() {
            return Err(format!("dictionary index out of range: {}", idx));
        }
        out.push(dict_values[idx as usize]);
    }
    Ok(out)
}

pub fn apply_int64_dictionary_safe(
    dict_values: Vec<i64>,
    indices: Vec<i32>,
) -> Result<Vec<i64>, String> {
    let mut out = Vec::with_capacity(indices.len());
    for idx in indices {
        if idx < 0 || idx as usize >= dict_values.len() {
            return Err(format!("dictionary index out of range: {}", idx));
        }
        out.push(dict_values[idx as usize]);
    }
    Ok(out)
}

pub fn apply_byte_array_dictionary_safe(
    dict_values: Vec<Vec<u8>>,
    indices: Vec<i32>,
) -> Result<Vec<Vec<u8>>, String> {
    let mut out = Vec::with_capacity(indices.len());
    for idx in indices {
        if idx < 0 || idx as usize >= dict_values.len() {
            return Err(format!("dictionary index out of range: {}", idx));
        }
        out.push(dict_values[idx as usize].clone());
    }
    Ok(out)
}
