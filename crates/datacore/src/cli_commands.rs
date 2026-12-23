// CLI subcommand dispatchers.

use crate::interface::cli::{acl, cluster, group, health, offset, share_group};

pub fn run_topic(args: Vec<String>) -> Result<(), String> {
    crate::interface::cli::broker_client::run_topic(&args)
}

pub fn run_produce(args: Vec<String>) -> Result<(), String> {
    crate::interface::cli::broker_client::run_produce(&args)
}

pub fn run_consume(args: Vec<String>) -> Result<(), String> {
    crate::interface::cli::broker_client::run_consume(&args)
}

pub fn run_group(args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("list");
    let opts = group::parse_group_options(args.iter().skip(1).cloned().collect());
    match sub {
        "list" => group::run_group_list(opts),
        "describe" => group::run_group_describe(opts),
        "delete" => group::run_group_delete(opts),
        "reset-offset" => group::run_group_reset_offset(opts),
        other => Err(format!("unknown group subcommand: {}", other)),
    }
}

pub fn run_share_group(args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("list");
    let opts = share_group::parse_share_group_options(args.iter().skip(1).cloned().collect());
    match sub {
        "list" => share_group::run_share_group_list(opts),
        "describe" => share_group::run_share_group_describe(opts),
        "delete" => share_group::run_share_group_delete(opts),
        other => Err(format!("unknown share-group subcommand: {}", other)),
    }
}

pub fn run_acl(args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("list");
    let opts = acl::parse_acl_options(args.iter().skip(1).cloned().collect());
    match sub {
        "create" => acl::run_acl_create(opts),
        "list" => acl::run_acl_list(opts),
        "delete" => acl::run_acl_delete(opts),
        other => Err(format!("unknown acl subcommand: {}", other)),
    }
}

pub fn run_cluster(args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("describe");
    let opts = cluster::parse_cluster_options(args.iter().skip(1).cloned().collect());
    match sub {
        "describe" => cluster::run_cluster_describe(opts),
        "brokers" => cluster::run_cluster_brokers(opts),
        "config" => cluster::run_cluster_config(opts),
        other => Err(format!("unknown cluster subcommand: {}", other)),
    }
}

pub fn run_offset(args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("get");
    let opts = offset::parse_offset_options(args.iter().skip(1).cloned().collect());
    match sub {
        "get" => offset::run_offset_get(opts),
        "set" => offset::run_offset_set(opts),
        other => Err(format!("unknown offset subcommand: {}", other)),
    }
}

pub fn run_health_check(args: Vec<String>) -> Result<(), String> {
    health::run_health(health::parse_health_options(args))
}

pub fn run_readiness_check(args: Vec<String>) -> Result<(), String> {
    health::run_readiness(health::parse_health_options(args))
}

pub fn run_liveness_check(args: Vec<String>) -> Result<(), String> {
    health::run_liveness(health::parse_health_options(args))
}
