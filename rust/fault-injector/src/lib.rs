use chronicle_recorder::Envelope;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Scenario {
    pub name: String,
    pub seed: u64,
    pub faults: Vec<Fault>,
    pub expected: Expected,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fault {
    #[serde(rename = "type")]
    pub kind: String,
    pub event_type: Option<String>,
    pub count: Option<usize>,
    pub milliseconds: Option<u64>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Expected {
    pub duplicate_business_effects: usize,
    pub invariants: String,
    pub live_replay_hash_match: bool,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioReport {
    pub scenario: String,
    pub transport_deliveries: usize,
    pub unique_events: usize,
    pub replay_result: String,
    pub invariant_violations: usize,
}

pub fn inject(scenario: &Scenario, source: &[Envelope]) -> Vec<Envelope> {
    let mut rng = ChaCha8Rng::seed_from_u64(scenario.seed);
    let mut result = source.to_vec();
    for fault in &scenario.faults {
        let matches = |event: &&Envelope| {
            fault
                .event_type
                .as_ref()
                .is_none_or(|kind| &event.event_type == kind)
        };
        match fault.kind.as_str() {
            "duplicate" => {
                if let Some(event) = result.iter().find(matches).cloned() {
                    for _ in 0..fault.count.unwrap_or(1) {
                        result.push(event.clone());
                    }
                }
            }
            "loss" => {
                if let Some(index) = result.iter().position(|e| matches(&e)) {
                    result.remove(index);
                }
            }
            "reorder" => {
                if result.len() > 1 {
                    let a = rng.random_range(0..result.len());
                    let b = rng.random_range(0..result.len());
                    result.swap(a, b);
                }
            }
            "delay" => {
                if let Some(event) = result.iter_mut().find(|e| matches(&&**e)) {
                    event.occurred_at +=
                        chrono::Duration::milliseconds(fault.milliseconds.unwrap_or(500) as i64);
                }
            }
            "crash-after-commit" | "consumer-stop" | "corrupt-recorded-event" => {}
            _ => {}
        }
    }
    result
}

pub fn run(scenario: &Scenario, source: &[Envelope]) -> ScenarioReport {
    let delivered = inject(scenario, source);
    let state = replay_core::replay(&delivered);
    let violations = state
        .as_ref()
        .map(invariant_engine::verify)
        .map(|v| v.len())
        .unwrap_or(1);
    let unique = delivered
        .iter()
        .map(|e| e.event_id)
        .collect::<std::collections::HashSet<_>>()
        .len();
    ScenarioReport {
        scenario: scenario.name.clone(),
        transport_deliveries: delivered.len(),
        unique_events: unique,
        replay_result: if violations == 0 {
            "PASS".into()
        } else {
            "FAIL".into()
        },
        invariant_violations: violations,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scenario_yaml_is_seeded() {
        let scenario: Scenario = serde_yaml::from_str(include_str!(
            "../../../scenarios/duplicate-ledger-event.yml"
        ))
        .unwrap();
        assert_eq!(scenario.seed, 42);
        assert_eq!(scenario.faults[0].kind, "duplicate");
    }
}
