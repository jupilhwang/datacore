// Kafka ACL CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

#[derive(Clone)]
pub struct AclOptions {
    pub bootstrap_server: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub permission: String,
}

pub fn parse_acl_options(args: Vec<String>) -> AclOptions {
    let mut opts = AclOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        principal: String::new(),
        host: "*".to_string(),
        operation: "READ".to_string(),
        resource_type: "TOPIC".to_string(),
        resource_name: String::new(),
        pattern_type: "LITERAL".to_string(),
        permission: "ALLOW".to_string(),
    };
    let mut i = 0isize;
    while (i as usize) < args.len() {
        let a = args[i as usize].clone();
        let (flag, inline) = match a.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (a.clone(), None),
        };
        let mut value = || -> String {
            if let Some(v) = &inline {
                v.clone()
            } else {
                i += 1;
                arg_or_default(&args, i)
            }
        };
        match flag.as_str() {
            "--bootstrap-server" | "-b" => opts.bootstrap_server = value(),
            "--principal" => opts.principal = value(),
            "--host" => opts.host = value(),
            "--operation" => opts.operation = value(),
            "--resource-type" => opts.resource_type = value(),
            "--resource-name" | "--name" => opts.resource_name = value(),
            "--pattern-type" => opts.pattern_type = value(),
            "--permission" => opts.permission = value(),
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_acl_create(opts: AclOptions) -> Result<(), String> {
    if opts.principal.is_empty() || opts.resource_name.is_empty() {
        return Err("principal and resource name are required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    let body = build_create_acls_request(
        opts.principal.clone(),
        opts.host.clone(),
        resource_type_to_code(opts.resource_type.clone()),
        opts.resource_name.clone(),
        pattern_type_to_code(opts.pattern_type.clone()),
        operation_to_code(opts.operation.clone()),
        permission_to_code(opts.permission.clone()),
    );
    send_kafka_request(conn.try_clone().map_err(|e| e.to_string())?, 30, 0, body)?;
    let resp = read_kafka_response(conn)?;
    println!("Create ACL response ({} bytes)", resp.len());
    Ok(())
}

pub fn run_acl_list(opts: AclOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    let body = build_describe_acls_request(
        opts.principal.clone(),
        opts.host.clone(),
        resource_type_to_code(opts.resource_type.clone()),
        opts.resource_name.clone(),
        pattern_type_to_code(opts.pattern_type.clone()),
        operation_to_code(opts.operation.clone()),
        permission_to_code(opts.permission.clone()),
    );
    send_kafka_request(conn.try_clone().map_err(|e| e.to_string())?, 29, 0, body)?;
    let resp = read_kafka_response(conn)?;
    for e in parse_describe_acls_response(resp) {
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}",
            e.resource_type, e.resource_name, e.pattern_type, e.principal, e.host, e.permission
        );
    }
    Ok(())
}

pub fn run_acl_delete(opts: AclOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    let body = build_delete_acls_request(
        opts.principal.clone(),
        opts.host.clone(),
        resource_type_to_code(opts.resource_type.clone()),
        opts.resource_name.clone(),
        pattern_type_to_code(opts.pattern_type.clone()),
        operation_to_code(opts.operation.clone()),
        permission_to_code(opts.permission.clone()),
    );
    send_kafka_request(conn.try_clone().map_err(|e| e.to_string())?, 31, 0, body)?;
    let resp = read_kafka_response(conn)?;
    println!("Delete ACL response ({} bytes)", resp.len());
    Ok(())
}

pub fn print_acl_help() {
    println!("Usage: datacore acl <create|list|delete> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --principal <User:name>");
    println!("  --host <host|*>");
    println!("  --operation <READ|WRITE|...>");
    println!("  --resource-type <TOPIC|GROUP|CLUSTER|...>");
    println!("  --resource-name <name>");
    println!("  --pattern-type <LITERAL|PREFIXED|...>");
    println!("  --permission <ALLOW|DENY>");
}

pub struct AclEntry {
    pub resource_type: String,
    pub resource_name: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub permission: String,
    pub pattern_type: String,
}

pub fn resource_type_to_code(resource_type: String) -> u8 {
    match resource_type.to_uppercase().as_str() {
        "UNKNOWN" => 0,
        "ANY" => 1,
        "TOPIC" => 2,
        "GROUP" => 3,
        "CLUSTER" => 4,
        "TRANSACTIONAL_ID" | "TRANSACTIONALID" => 5,
        "DELEGATION_TOKEN" => 6,
        "USER" => 7,
        _ => 0,
    }
}
pub fn operation_to_code(operation: String) -> u8 {
    match operation.to_uppercase().as_str() {
        "UNKNOWN" => 0,
        "ANY" => 1,
        "ALL" => 2,
        "READ" => 3,
        "WRITE" => 4,
        "CREATE" => 5,
        "DELETE" => 6,
        "ALTER" => 7,
        "DESCRIBE" => 8,
        "CLUSTER_ACTION" | "CLUSTERACTION" => 9,
        "DESCRIBE_CONFIGS" => 10,
        "ALTER_CONFIGS" => 11,
        "IDEMPOTENT_WRITE" => 12,
        _ => 0,
    }
}
pub fn permission_to_code(permission: String) -> u8 {
    match permission.to_uppercase().as_str() {
        "UNKNOWN" => 0,
        "ANY" => 1,
        "ALLOW" => 2,
        "DENY" => 3,
        _ => 0,
    }
}
pub fn pattern_type_to_code(pattern_type: String) -> u8 {
    match pattern_type.to_uppercase().as_str() {
        "UNKNOWN" => 0,
        "ANY" => 1,
        "MATCH" => 2,
        "LITERAL" => 3,
        "PREFIXED" => 4,
        _ => 0,
    }
}
pub fn resource_type_from_code(code: u8) -> String {
    match code {
        0 => "UNKNOWN",
        1 => "ANY",
        2 => "TOPIC",
        3 => "GROUP",
        4 => "CLUSTER",
        5 => "TRANSACTIONAL_ID",
        6 => "DELEGATION_TOKEN",
        7 => "USER",
        _ => "UNKNOWN",
    }
    .to_string()
}
pub fn operation_from_code(code: u8) -> String {
    match code {
        0 => "UNKNOWN",
        1 => "ANY",
        2 => "ALL",
        3 => "READ",
        4 => "WRITE",
        5 => "CREATE",
        6 => "DELETE",
        7 => "ALTER",
        8 => "DESCRIBE",
        9 => "CLUSTER_ACTION",
        10 => "DESCRIBE_CONFIGS",
        11 => "ALTER_CONFIGS",
        12 => "IDEMPOTENT_WRITE",
        _ => "UNKNOWN",
    }
    .to_string()
}
pub fn permission_from_code(code: u8) -> String {
    match code {
        0 => "UNKNOWN",
        1 => "ANY",
        2 => "ALLOW",
        3 => "DENY",
        _ => "UNKNOWN",
    }
    .to_string()
}

pub fn build_create_acls_request(
    principal: String,
    host: String,
    resource_type: u8,
    resource_name: String,
    pattern_type: u8,
    operation: u8,
    permission: u8,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_i8(resource_type as i8);
    w.write_string(resource_name);
    w.write_i8(pattern_type as i8);
    w.write_string(principal);
    w.write_string(host);
    w.write_i8(operation as i8);
    w.write_i8(permission as i8);
    w.bytes()
}

pub fn build_describe_acls_request(
    principal: String,
    host: String,
    resource_type: u8,
    resource_name: String,
    pattern_type: u8,
    operation: u8,
    permission: u8,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_i8(resource_type as i8);
    w.write_nullable_string(if resource_name.is_empty() {
        None
    } else {
        Some(resource_name)
    });
    w.write_i8(pattern_type as i8);
    w.write_nullable_string(if principal.is_empty() {
        None
    } else {
        Some(principal)
    });
    w.write_nullable_string(if host.is_empty() { None } else { Some(host) });
    w.write_i8(operation as i8);
    w.write_i8(permission as i8);
    w.bytes()
}

pub fn build_delete_acls_request(
    principal: String,
    host: String,
    resource_type: u8,
    resource_name: String,
    pattern_type: u8,
    operation: u8,
    permission: u8,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_i8(resource_type as i8);
    w.write_nullable_string(if resource_name.is_empty() {
        None
    } else {
        Some(resource_name)
    });
    w.write_i8(pattern_type as i8);
    w.write_nullable_string(if principal.is_empty() {
        None
    } else {
        Some(principal)
    });
    w.write_nullable_string(if host.is_empty() { None } else { Some(host) });
    w.write_i8(operation as i8);
    w.write_i8(permission as i8);
    w.bytes()
}

pub fn parse_describe_acls_response(response: Vec<u8>) -> Vec<AclEntry> {
    let mut r = new_reader(response);
    let Ok(_corr) = r.read_i32() else {
        return Vec::new();
    };
    let _throttle = r.read_i32().unwrap_or(0);
    let _error = r.read_i16().unwrap_or(0);
    let resource_count = r.read_array_len().unwrap_or(0);
    let mut out = Vec::new();
    for _ in 0..resource_count {
        let rt = r.read_i8().unwrap_or(0) as u8;
        let rn = r.read_string().unwrap_or_default();
        let pt = r.read_i8().unwrap_or(0) as u8;
        let acl_count = r.read_array_len().unwrap_or(0);
        for _ in 0..acl_count {
            let principal = r.read_string().unwrap_or_default();
            let host = r.read_string().unwrap_or_default();
            let op = r.read_i8().unwrap_or(0) as u8;
            let perm = r.read_i8().unwrap_or(0) as u8;
            out.push(AclEntry {
                resource_type: resource_type_from_code(rt),
                resource_name: rn.clone(),
                principal,
                host,
                operation: operation_from_code(op),
                permission: permission_from_code(perm),
                pattern_type: match pt {
                    1 => "ANY".to_string(),
                    2 => "MATCH".to_string(),
                    3 => "LITERAL".to_string(),
                    4 => "PREFIXED".to_string(),
                    _ => "UNKNOWN".to_string(),
                },
            });
        }
    }
    out
}
