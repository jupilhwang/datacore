// S3 key parsing and identifier validation.

pub const max_identifier_length: i64 = 255;

pub fn parse_partition_key(partition_key: String) -> Result<(String, isize), String> {
    let idx = partition_key
        .rfind(':')
        .ok_or_else(|| format!("invalid partition key: {}", partition_key))?;
    let topic = partition_key[..idx].to_string();
    let partition = partition_key[idx + 1..]
        .parse::<isize>()
        .map_err(|_| format!("invalid partition key: {}", partition_key))?;
    if topic.is_empty() || partition < 0 {
        return Err(format!("invalid partition key: {}", partition_key));
    }
    Ok((topic, partition))
}

pub fn validate_identifier(value: String, field_name: String) -> Result<(), String> {
    if value.is_empty() {
        return Err(format!("{} must not be empty", field_name));
    }
    if value.len() > max_identifier_length as usize {
        return Err(format!(
            "{} exceeds max length {}",
            field_name, max_identifier_length
        ));
    }
    if value.contains('/') || value.contains('\\') || value == "." || value == ".." {
        return Err(format!("invalid characters in {}", field_name));
    }
    Ok(())
}
