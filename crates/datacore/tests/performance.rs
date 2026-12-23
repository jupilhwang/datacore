mod common;

use common::BrokerHarness;
use datacore::interface::cli::broker_client::{decode_record_batches, KafkaClient};
use std::time::Instant;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[test]
fn test_rust_broker_e2e_performance() {
    let messages: usize = std::env::var("PERF_MESSAGES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000);
    let size: usize = std::env::var("PERF_MESSAGE_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1024);
    let topic = "rust-perf";
    let harness = BrokerHarness::start();
    let mut client = KafkaClient::connect(&harness.addr).expect("connect client");
    client.create_topic(topic, 1).expect("create topic");

    let payload = vec![b'x'; size];
    for _ in 0..20 {
        client
            .produce(topic, 0, b"warmup", &payload)
            .expect("warmup produce");
    }

    let mut latencies_ms = Vec::with_capacity(messages);
    let produce_start = Instant::now();
    for i in 0..messages {
        let key = format!("k{}", i);
        let call = Instant::now();
        client
            .produce(topic, 0, key.as_bytes(), &payload)
            .expect("produce");
        latencies_ms.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let produce_elapsed = produce_start.elapsed().as_secs_f64();
    latencies_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let produce_msg_s = messages as f64 / produce_elapsed.max(1e-9);
    let produce_mb_s = (messages * size) as f64 / (1024.0 * 1024.0) / produce_elapsed.max(1e-9);
    println!(
        "PERF produce messages={} size={} duration_ms={:.2} msg_per_sec={:.1} mb_per_sec={:.2} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3}",
        messages,
        size,
        produce_elapsed * 1000.0,
        produce_msg_s,
        produce_mb_s,
        percentile(&latencies_ms, 0.50),
        percentile(&latencies_ms, 0.95),
        percentile(&latencies_ms, 0.99),
    );

    let fetch_start = Instant::now();
    let mut offset = 0i64;
    let mut consumed = 0usize;
    let max_bytes = (size * 4).max(1024 * 1024) as i32;
    while consumed < messages {
        let (high_watermark, raw) = client.fetch(topic, 0, offset, max_bytes).expect("fetch");
        let batch = decode_record_batches(&raw).expect("decode fetch batch");
        if batch.is_empty() {
            if offset >= high_watermark {
                break;
            }
            continue;
        }
        for (off, _ts, _key, value) in batch {
            if off < offset {
                continue;
            }
            offset = off + 1;
            consumed += 1;
            assert_eq!(value.len(), size);
            if consumed >= messages {
                break;
            }
        }
    }
    let fetch_elapsed = fetch_start.elapsed().as_secs_f64();
    let consume_msg_s = consumed as f64 / fetch_elapsed.max(1e-9);
    let consume_mb_s = (consumed * size) as f64 / (1024.0 * 1024.0) / fetch_elapsed.max(1e-9);
    println!(
        "PERF consume records={} size={} duration_ms={:.2} msg_per_sec={:.1} mb_per_sec={:.2}",
        consumed,
        size,
        fetch_elapsed * 1000.0,
        consume_msg_s,
        consume_mb_s,
    );
    assert_eq!(
        consumed, messages,
        "all produced messages must be fetched back"
    );
    assert!(
        produce_msg_s > 1.0,
        "produce throughput unexpectedly low: {}",
        produce_msg_s
    );
    assert!(
        consume_msg_s > 1.0,
        "consume throughput unexpectedly low: {}",
        consume_msg_s
    );
}
