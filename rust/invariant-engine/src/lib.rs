use replay_core::PaymentState;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Violation {
    pub code: String,
    pub message: String,
}

pub fn verify(state: &PaymentState) -> Vec<Violation> {
    let mut result = Vec::new();
    if state.ledger_debits != state.ledger_credits {
        result.push(Violation {
            code: "UNBALANCED_LEDGER".into(),
            message: "ledger debits differ from credits".into(),
        });
    }
    if money(&state.refunded_amount) > money(&state.amount) {
        result.push(Violation {
            code: "REFUND_EXCEEDS_PAYMENT".into(),
            message: "refunded amount exceeds captured amount".into(),
        });
    }
    result
}

fn money(value: &str) -> i64 {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    whole.parse::<i64>().unwrap_or(0) * 100 + format!("{fraction:0<2}").parse::<i64>().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use replay_core::PaymentState;
    #[test]
    fn detects_unbalanced_projection() {
        let state = PaymentState {
            ledger_debits: "10.00".into(),
            ledger_credits: "9.00".into(),
            ..Default::default()
        };
        assert_eq!(verify(&state)[0].code, "UNBALANCED_LEDGER");
    }
}
