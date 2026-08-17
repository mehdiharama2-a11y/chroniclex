use chronicle_recorder::Envelope;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplayError {
    #[error("expected exactly one causal root, found {0}")]
    InvalidRootCount(usize),
    #[error("orphan event {event_id}: cause {cause_id} does not exist")]
    Orphan { event_id: Uuid, cause_id: Uuid },
    #[error("causal cycle detected")]
    Cycle,
    #[error("mixed correlation IDs")]
    MixedCorrelation,
    #[error("unsupported schema version {0}")]
    UnsupportedSchema(i32),
    #[error("invalid transition: {0}")]
    InvalidTransition(String),
    #[error("invalid event payload: {0}")]
    InvalidPayload(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PaymentStatus {
    Empty,
    Pending,
    Captured,
    Completed,
    PartiallyRefunded,
    Refunded,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PaymentState {
    pub payment_reference: Option<String>,
    pub amount: String,
    pub currency: Option<String>,
    pub status: PaymentStatus,
    pub ledger_debits: String,
    pub ledger_credits: String,
    pub refunded_amount: String,
    pub processed_event_ids: Vec<Uuid>,
}

impl Default for PaymentState {
    fn default() -> Self {
        Self {
            payment_reference: None,
            amount: "0.00".into(),
            currency: None,
            status: PaymentStatus::Empty,
            ledger_debits: "0.00".into(),
            ledger_credits: "0.00".into(),
            refunded_amount: "0.00".into(),
            processed_event_ids: vec![],
        }
    }
}

pub fn stable_topological(events: &[Envelope]) -> Result<Vec<Envelope>, ReplayError> {
    if events.is_empty() {
        return Err(ReplayError::InvalidRootCount(0));
    }
    let correlation = events[0].correlation_id;
    if events.iter().any(|e| e.correlation_id != correlation) {
        return Err(ReplayError::MixedCorrelation);
    }
    if let Some(version) = events
        .iter()
        .find(|e| e.schema_version != 1)
        .map(|e| e.schema_version)
    {
        return Err(ReplayError::UnsupportedSchema(version));
    }
    // Transport redelivery is expected. Build the causal graph from unique event IDs so
    // duplicate deliveries cannot create extra roots or inflate edge indegrees.
    let by_id: HashMap<Uuid, &Envelope> = events.iter().map(|e| (e.event_id, e)).collect();
    let unique_events: Vec<&Envelope> = by_id.values().copied().collect();
    let roots = unique_events
        .iter()
        .filter(|e| e.causation_id.is_none())
        .count();
    if roots != 1 {
        return Err(ReplayError::InvalidRootCount(roots));
    }
    let mut indegree: HashMap<Uuid, usize> =
        unique_events.iter().map(|e| (e.event_id, 0)).collect();
    let mut children: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
    for event in &unique_events {
        if let Some(cause) = event.causation_id {
            if !by_id.contains_key(&cause) {
                return Err(ReplayError::Orphan {
                    event_id: event.event_id,
                    cause_id: cause,
                });
            }
            *indegree.get_mut(&event.event_id).unwrap() += 1;
            children.entry(cause).or_default().push(event.event_id);
        }
    }
    let mut ready: BTreeSet<(chrono::DateTime<chrono::Utc>, Uuid)> = unique_events
        .iter()
        .filter(|e| indegree[&e.event_id] == 0)
        .map(|e| (e.occurred_at, e.event_id))
        .collect();
    let mut ordered = Vec::with_capacity(unique_events.len());
    while let Some(key) = ready.pop_first() {
        let event = (*by_id[&key.1]).clone();
        ordered.push(event.clone());
        for child in children.get(&event.event_id).into_iter().flatten() {
            let value = indegree.get_mut(child).unwrap();
            *value -= 1;
            if *value == 0 {
                let next = by_id[child];
                ready.insert((next.occurred_at, next.event_id));
            }
        }
    }
    if ordered.len() != unique_events.len() {
        return Err(ReplayError::Cycle);
    }
    Ok(ordered)
}

pub fn replay(events: &[Envelope]) -> Result<PaymentState, ReplayError> {
    let mut state = PaymentState::default();
    for event in stable_topological(events)? {
        reduce(&mut state, &event)?;
    }
    Ok(state)
}

pub fn reduce(state: &mut PaymentState, event: &Envelope) -> Result<(), ReplayError> {
    if state.processed_event_ids.contains(&event.event_id) {
        return Ok(());
    }
    let value = |name: &str| {
        event
            .payload
            .get(name)
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                ReplayError::InvalidPayload(format!("{} missing {name}", event.event_type))
            })
    };
    match event.event_type.as_str() {
        "payment.requested" if state.status == PaymentStatus::Empty => {
            state.payment_reference = Some(value("paymentReference")?.into());
            state.amount = normalize_money(value("amount")?)?;
            state.currency = Some(value("currency")?.into());
            state.status = PaymentStatus::Pending;
        }
        "payment.captured" if state.status == PaymentStatus::Pending => {
            state.status = PaymentStatus::Captured
        }
        "ledger.posting.requested" if state.status == PaymentStatus::Captured => {}
        "ledger.posted" if state.status == PaymentStatus::Captured => {
            check_currency(state, value("currency")?)?;
            state.ledger_debits = normalize_money(value("debits")?)?;
            state.ledger_credits = normalize_money(value("credits")?)?;
            state.status = PaymentStatus::Completed;
        }
        "payment.refunded"
            if matches!(
                state.status,
                PaymentStatus::Completed | PaymentStatus::PartiallyRefunded
            ) =>
        {
            check_currency(state, value("currency")?)?;
            let total = cents(&state.refunded_amount)? + cents(value("amount")?)?;
            if total > cents(&state.amount)? {
                return Err(ReplayError::InvalidTransition(
                    "refund exceeds captured amount".into(),
                ));
            }
            state.refunded_amount = money(total);
            state.status = if total == cents(&state.amount)? {
                PaymentStatus::Refunded
            } else {
                PaymentStatus::PartiallyRefunded
            };
        }
        "payment.requested"
        | "payment.captured"
        | "ledger.posting.requested"
        | "ledger.posted"
        | "payment.refunded" => {
            return Err(ReplayError::InvalidTransition(format!(
                "{} after {:?}",
                event.event_type, state.status
            )));
        }
        _ => {}
    }
    state.processed_event_ids.push(event.event_id);
    state.processed_event_ids.sort();
    Ok(())
}

pub fn state_hash(state: &PaymentState) -> Result<String, ReplayError> {
    let canonical =
        serde_jcs::to_vec(state).map_err(|e| ReplayError::InvalidPayload(e.to_string()))?;
    Ok(hex::encode(Sha256::digest(canonical)))
}

fn check_currency(state: &PaymentState, currency: &str) -> Result<(), ReplayError> {
    if state.currency.as_deref() != Some(currency) {
        return Err(ReplayError::InvalidTransition("currency changed".into()));
    }
    Ok(())
}
fn normalize_money(value: &str) -> Result<String, ReplayError> {
    Ok(money(cents(value)?))
}
fn cents(value: &str) -> Result<i64, ReplayError> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if fraction.len() > 2 {
        return Err(ReplayError::InvalidPayload(format!(
            "money has excess scale: {value}"
        )));
    }
    let whole: i64 = whole
        .parse()
        .map_err(|_| ReplayError::InvalidPayload(format!("invalid money: {value}")))?;
    let fraction: i64 = format!("{fraction:0<2}")
        .parse()
        .map_err(|_| ReplayError::InvalidPayload(format!("invalid money: {value}")))?;
    Ok(whole * 100 + fraction)
}
fn money(value: i64) -> String {
    format!("{}.{:02}", value / 100, value.abs() % 100)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    fn envelope(id: u128, cause: Option<u128>, kind: &str, payload: serde_json::Value) -> Envelope {
        Envelope {
            event_id: Uuid::from_u128(id),
            event_type: kind.into(),
            schema_version: 1,
            correlation_id: Uuid::from_u128(99),
            causation_id: cause.map(Uuid::from_u128),
            producer: "test".into(),
            occurred_at: Utc.timestamp_opt(id as i64, 0).unwrap(),
            payload,
        }
    }
    #[test]
    fn stable_replay_is_order_independent() {
        let requested = envelope(
            1,
            None,
            "payment.requested",
            json!({"paymentReference":"p1","amount":"10.00","currency":"USD"}),
        );
        let captured = envelope(2, Some(1), "payment.captured", json!({}));
        let posted = envelope(
            3,
            Some(2),
            "ledger.posted",
            json!({"debits":"10.00","credits":"10.00","currency":"USD"}),
        );
        let a = replay(&[posted.clone(), requested.clone(), captured.clone()]).unwrap();
        let b = replay(&[requested, captured, posted]).unwrap();
        assert_eq!(state_hash(&a).unwrap(), state_hash(&b).unwrap());
        assert_eq!(a.status, PaymentStatus::Completed);
    }
    #[test]
    fn duplicate_deliveries_are_replayed_once() {
        let requested = envelope(
            1,
            None,
            "payment.requested",
            json!({"paymentReference":"p1","amount":"10.00","currency":"USD"}),
        );
        let captured = envelope(2, Some(1), "payment.captured", json!({}));
        let state = replay(&[requested.clone(), captured.clone(), captured, requested]).unwrap();
        assert_eq!(state.status, PaymentStatus::Captured);
        assert_eq!(state.processed_event_ids.len(), 2);
    }
    #[test]
    fn orphan_is_rejected() {
        let event = envelope(2, Some(1), "payment.captured", json!({}));
        assert!(matches!(
            replay(&[event]),
            Err(ReplayError::InvalidRootCount(0))
        ));
    }
    #[test]
    fn refund_above_capture_is_rejected() {
        let requested = envelope(
            1,
            None,
            "payment.requested",
            json!({"paymentReference":"p1","amount":"10.00","currency":"USD"}),
        );
        let captured = envelope(2, Some(1), "payment.captured", json!({}));
        let posted = envelope(
            3,
            Some(2),
            "ledger.posted",
            json!({"debits":"10.00","credits":"10.00","currency":"USD"}),
        );
        let refund = envelope(
            4,
            Some(3),
            "payment.refunded",
            json!({"amount":"11.00","currency":"USD"}),
        );
        assert!(replay(&[requested, captured, posted, refund]).is_err());
    }
    #[test]
    fn rust_projection_matches_shared_contract_hash() {
        let state: PaymentState = serde_json::from_str(include_str!(
            "../../../contracts/fixtures/payment-state-v1.json"
        ))
        .unwrap();
        let expected = include_str!("../../../contracts/fixtures/payment-state-v1.sha256").trim();
        assert_eq!(state_hash(&state).unwrap(), expected);
    }
}
