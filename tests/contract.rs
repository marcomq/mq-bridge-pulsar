//! mq-bridge's delivery contract (`mq_bridge::test_utils::contract`), the
//! checks every built-in broker passes, run against the Pulsar endpoint.

use mq_bridge::test_utils::{contract::Contract, run_test_with_docker};
use serde_json::json;

fn pulsar(config: serde_json::Value) -> serde_json::Value {
    json!({ "custom": { "name": "pulsar", "config": config } })
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn pulsar_meets_the_delivery_contract() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        mq_bridge_pulsar::register().expect("register Pulsar endpoint");
        let input = pulsar(json!({
            "url": "pulsar://localhost:6650",
            "topic": "contract-$ID",
            "subscription": "contract-$ID",
            "initial_position": "earliest"
        }));
        let output = pulsar(json!({
            "url": "pulsar://localhost:6650",
            "topic": "contract-$ID",
            "partition_key": "contract_key"
        }));

        let report = Contract::new("pulsar", input, output).run().await;
        println!("{report}");
        report.assert_passed();
    })
    .await;
}
