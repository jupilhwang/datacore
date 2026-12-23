mod common;

use common::BrokerHarness;

#[test]
fn test_rust_broker_e2e_cli() {
    let harness = BrokerHarness::start();
    let broker_arg = format!("--broker={}", harness.addr);

    let health = harness.cli(&["health", &broker_arg]);
    assert!(
        health.status.success(),
        "health failed: {}",
        String::from_utf8_lossy(&health.stderr)
    );
    assert!(String::from_utf8_lossy(&health.stdout).contains("OK: broker"));

    let create = harness.cli(&["topic", "create", "rust-e2e", "--partitions=2", &broker_arg]);
    assert!(
        create.status.success(),
        "topic create failed: {}",
        String::from_utf8_lossy(&create.stderr)
    );
    assert!(String::from_utf8_lossy(&create.stdout).contains("Created topic 'rust-e2e'"));

    let list = harness.cli(&["topic", "list", &broker_arg]);
    assert!(list.status.success());
    let list_out = String::from_utf8_lossy(&list.stdout);
    assert!(
        list_out.contains("rust-e2e\tpartitions=2"),
        "list={}",
        list_out
    );

    let describe = harness.cli(&["topic", "describe", "rust-e2e", &broker_arg]);
    assert!(
        describe.status.success(),
        "describe failed: {}",
        String::from_utf8_lossy(&describe.stderr)
    );
    let desc_out = String::from_utf8_lossy(&describe.stdout);
    assert!(desc_out.contains("Topic: rust-e2e"), "desc={}", desc_out);
    assert!(desc_out.contains("partitions=[0, 1]"), "desc={}", desc_out);

    for (key, value) in [("k1", "hello-rust"), ("k2", "second-message")] {
        let produce = harness.cli(&[
            "produce",
            "rust-e2e",
            value,
            &format!("--key={}", key),
            "--partition=0",
            &broker_arg,
        ]);
        assert!(
            produce.status.success(),
            "produce failed: {}",
            String::from_utf8_lossy(&produce.stderr)
        );
        assert!(String::from_utf8_lossy(&produce.stdout).contains("Produced message"));
    }

    let consume = harness.cli(&[
        "consume",
        "rust-e2e",
        "--partition=0",
        "--from-beginning",
        "--max-messages=2",
        &broker_arg,
    ]);
    assert!(
        consume.status.success(),
        "consume failed: {}",
        String::from_utf8_lossy(&consume.stderr)
    );
    let consume_out = String::from_utf8_lossy(&consume.stdout);
    assert!(
        consume_out.contains("value=hello-rust"),
        "consume={}",
        consume_out
    );
    assert!(
        consume_out.contains("value=second-message"),
        "consume={}",
        consume_out
    );

    let delete = harness.cli(&["topic", "delete", "rust-e2e", &broker_arg]);
    assert!(
        delete.status.success(),
        "delete failed: {}",
        String::from_utf8_lossy(&delete.stderr)
    );
    let list_after = harness.cli(&["topic", "list", &broker_arg]);
    assert!(list_after.status.success());
    assert!(!String::from_utf8_lossy(&list_after.stdout).contains("rust-e2e"));
}
