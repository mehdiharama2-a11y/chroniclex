use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Envelope {
    pub event_id: Uuid,
    pub event_type: String,
    pub schema_version: i32,
    pub correlation_id: Uuid,
    pub causation_id: Option<Uuid>,
    pub producer: String,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
}

impl Envelope {
    pub fn validate(&self) -> Result<()> {
        if self.event_type.trim().is_empty() || self.producer.trim().is_empty() {
            bail!("eventType and producer are required");
        }
        if self.schema_version != 1 {
            bail!("unsupported schemaVersion {}", self.schema_version);
        }
        if self.causation_id == Some(self.event_id) {
            bail!("event cannot cause itself");
        }
        Ok(())
    }

    pub fn canonical_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        serde_jcs::to_vec(self).context("canonical JSON encoding failed")
    }
}

pub fn chained_hash(previous: Option<&[u8]>, canonical: &[u8]) -> Vec<u8> {
    let mut digest = Sha256::new();
    if let Some(value) = previous {
        digest.update(value);
    }
    digest.update(canonical);
    digest.finalize().to_vec()
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecordOutcome {
    Inserted,
    Duplicate,
}

pub async fn record(
    pool: &PgPool,
    topic: &str,
    partition: i32,
    offset: i64,
    raw: &[u8],
) -> Result<RecordOutcome> {
    let event: Envelope = serde_json::from_slice(raw).context("invalid event JSON")?;
    let canonical = event.canonical_bytes()?;
    let mut tx = pool.begin().await?;

    if let Some(existing) = sqlx::query_scalar::<_, Value>(
        "SELECT canonical_payload FROM recorder.recorded_events WHERE event_id=$1",
    )
    .bind(event.event_id)
    .fetch_optional(&mut *tx)
    .await?
    {
        let existing_bytes = serde_jcs::to_vec(&existing)?;
        if existing_bytes == canonical {
            tx.commit().await?;
            return Ok(RecordOutcome::Duplicate);
        }
        sqlx::query("INSERT INTO recorder.integrity_violations(event_id,violation_type,details) VALUES ($1,'EVENT_ID_CONTENT_CONFLICT',$2)")
            .bind(event.event_id).bind("same eventId received with different canonical content")
            .execute(&mut *tx).await?;
        tx.commit().await?;
        bail!(
            "integrity violation: eventId {} has conflicting content",
            event.event_id
        );
    }

    let previous = lock_previous(&mut tx, topic, partition).await?;
    let hash = chained_hash(previous.as_deref(), &canonical);
    let canonical_json: Value = serde_json::from_slice(&canonical)?;
    sqlx::query(r#"
      INSERT INTO recorder.recorded_events(topic,partition,record_offset,event_id,correlation_id,causation_id,event_type,schema_version,producer,occurred_at,canonical_payload,previous_hash,event_hash)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
      "#)
      .bind(topic).bind(partition).bind(offset).bind(event.event_id).bind(event.correlation_id)
      .bind(event.causation_id).bind(event.event_type).bind(event.schema_version).bind(event.producer)
      .bind(event.occurred_at).bind(canonical_json).bind(previous).bind(hash).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(RecordOutcome::Inserted)
}

async fn lock_previous(
    tx: &mut Transaction<'_, Postgres>,
    topic: &str,
    partition: i32,
) -> Result<Option<Vec<u8>>> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1),$2)")
        .bind(topic)
        .bind(partition)
        .execute(&mut **tx)
        .await?;
    Ok(sqlx::query_scalar("SELECT event_hash FROM recorder.recorded_events WHERE topic=$1 AND partition=$2 ORDER BY append_sequence DESC LIMIT 1")
        .bind(topic).bind(partition).fetch_optional(&mut **tx).await?)
}

pub async fn verify_partition(pool: &PgPool, topic: &str, partition: i32) -> Result<u64> {
    type HashChainRow = (i64, Value, Option<Vec<u8>>, Vec<u8>);
    let rows: Vec<HashChainRow> = sqlx::query_as(
        "SELECT append_sequence,canonical_payload,previous_hash,event_hash FROM recorder.recorded_events WHERE topic=$1 AND partition=$2 ORDER BY append_sequence")
        .bind(topic).bind(partition).fetch_all(pool).await?;
    let mut previous: Option<Vec<u8>> = None;
    for (sequence, payload, stored_previous, stored_hash) in &rows {
        if stored_previous.as_deref() != previous.as_deref() {
            bail!("hash chain broken at append_sequence {sequence}: previous_hash mismatch");
        }
        let canonical = serde_jcs::to_vec(payload)?;
        let expected = chained_hash(previous.as_deref(), &canonical);
        if expected != *stored_hash {
            bail!("hash chain broken at append_sequence {sequence}: event_hash mismatch");
        }
        previous = Some(stored_hash.clone());
    }
    Ok(rows.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn event() -> Envelope {
        Envelope {
            event_id: Uuid::nil(),
            event_type: "payment.requested".into(),
            schema_version: 1,
            correlation_id: Uuid::nil(),
            causation_id: None,
            producer: "payment-service".into(),
            occurred_at: Utc.timestamp_opt(0, 0).unwrap(),
            payload: json!({"currency":"USD","amount":"10.00"}),
        }
    }

    #[test]
    fn canonicalization_is_stable() {
        let a = event().canonical_bytes().unwrap();
        let b: Envelope = serde_json::from_slice(&a).unwrap();
        assert_eq!(a, b.canonical_bytes().unwrap());
    }
    #[test]
    fn hash_depends_on_previous_link() {
        let bytes = event().canonical_bytes().unwrap();
        assert_ne!(
            chained_hash(None, &bytes),
            chained_hash(Some(&[1; 32]), &bytes)
        );
    }
    #[test]
    fn invalid_schema_is_rejected() {
        let mut value = event();
        value.schema_version = 2;
        assert!(
            value
                .validate()
                .unwrap_err()
                .to_string()
                .contains("unsupported")
        );
    }
}
