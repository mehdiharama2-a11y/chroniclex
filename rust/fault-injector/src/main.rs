use anyhow::Result;
use chronicle_recorder::Envelope;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let scenario_path = args
        .get(1)
        .map(String::as_str)
        .unwrap_or("scenarios/duplicate-ledger-event.yml");
    let fixture_path = args
        .get(2)
        .map(String::as_str)
        .unwrap_or("contracts/fixtures/payment-completed-v1.json");
    let scenario: fault_injector::Scenario =
        serde_yaml::from_str(&std::fs::read_to_string(scenario_path)?)?;
    let events: Vec<Envelope> = serde_json::from_slice(&std::fs::read(fixture_path)?)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&fault_injector::run(&scenario, &events))?
    );
    Ok(())
}
