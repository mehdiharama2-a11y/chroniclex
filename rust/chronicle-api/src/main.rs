use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
};
use chronicle_recorder::Envelope;
use futures::stream::{self, Stream};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tower_http::cors::CorsLayer;
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    admin_pool: Option<PgPool>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let pool = PgPoolOptions::new()
        .connect(&std::env::var("RECORDER_DATABASE_URL").context("RECORDER_DATABASE_URL required")?)
        .await?;
    let admin_pool = match std::env::var("ADMIN_DATABASE_URL") {
        Ok(url) => Some(
            PgPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await?,
        ),
        Err(_) => None,
    };
    let state = Arc::new(AppState { pool, admin_pool });
    let app = Router::new()
        .route("/health", get(|| async { Json(json!({"status":"UP"})) }))
        .route("/api/correlations", get(correlations))
        .route("/api/correlations/{id}", get(correlation))
        .route("/api/correlations/{id}/replay", post(replay))
        .route("/api/verify/{partition}", get(verify))
        .route("/api/events/stream", get(event_stream))
        .route("/api/dev/corrupt/{event_id}", post(corrupt))
        .layer(CorsLayer::permissive())
        .with_state(state);
    let address = std::env::var("CHRONICLE_API_ADDR").unwrap_or_else(|_| "0.0.0.0:8090".into());
    let listener = tokio::net::TcpListener::bind(address).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn correlations(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Correlation>>, ApiError> {
    let rows: Vec<(Uuid, i64, chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
        "SELECT correlation_id,count(*),min(occurred_at),max(occurred_at) FROM recorder.recorded_events GROUP BY correlation_id ORDER BY max(occurred_at) DESC")
        .fetch_all(&state.pool).await?;
    Ok(Json(
        rows.into_iter()
            .map(|r| Correlation {
                correlation_id: r.0,
                event_count: r.1,
                started_at: r.2,
                updated_at: r.3,
            })
            .collect(),
    ))
}

async fn correlation(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<Json<Vec<Value>>, ApiError> {
    Ok(Json(load_values(&state.pool, id).await?))
}

async fn replay(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    let values = load_values(&state.pool, id).await?;
    let events: Vec<Envelope> = values
        .into_iter()
        .map(serde_json::from_value)
        .collect::<Result<_, _>>()?;
    let replayed = replay_core::replay(&events).map_err(|e| ApiError::bad(e.to_string()))?;
    let hash = replay_core::state_hash(&replayed).map_err(|e| ApiError::bad(e.to_string()))?;
    let violations = invariant_engine::verify(&replayed);
    Ok(Json(
        json!({"state":replayed,"stateHash":hash,"violations":violations,"result":if violations.is_empty(){"PASS"}else{"FAIL"}}),
    ))
}

async fn verify(
    State(state): State<Arc<AppState>>,
    Path(partition): Path<i32>,
) -> Result<Json<Value>, ApiError> {
    let count = chronicle_recorder::verify_partition(&state.pool, "chronicle.events.v1", partition)
        .await
        .map_err(|e| ApiError::bad(e.to_string()))?;
    Ok(Json(
        json!({"partition":partition,"result":"PASS","events":count}),
    ))
}

async fn corrupt(
    State(state): State<Arc<AppState>>,
    Path(event_id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    let pool = state.admin_pool.as_ref().ok_or_else(|| {
        ApiError(
            StatusCode::FORBIDDEN,
            "controlled corruption disabled".into(),
        )
    })?;
    let mut tx = pool.begin().await?;
    sqlx::query("ALTER TABLE recorder.recorded_events DISABLE TRIGGER recorded_events_append_only")
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE recorder.recorded_events SET canonical_payload=jsonb_set(canonical_payload,'{payload,corrupted}','true'::jsonb,true) WHERE event_id=$1")
        .bind(event_id).execute(&mut *tx).await?;
    sqlx::query("ALTER TABLE recorder.recorded_events ENABLE TRIGGER recorded_events_append_only")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Json(json!({"eventId":event_id,"corrupted":true})))
}

async fn event_stream(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = stream::unfold((state, 0_i64), |(state, last)| async move {
        tokio::time::sleep(Duration::from_millis(750)).await;
        let row: Option<(i64,Value)>=sqlx::query_as("SELECT append_sequence,canonical_payload FROM recorder.recorded_events WHERE append_sequence>$1 ORDER BY append_sequence LIMIT 1")
            .bind(last).fetch_optional(&state.pool).await.ok().flatten();
        let next = row.as_ref().map(|r| r.0).unwrap_or(last);
        let data = row.map(|r| r.1.to_string()).unwrap_or_else(|| "{}".into());
        Some((Ok(Event::default().data(data)), (state, next)))
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn load_values(pool: &PgPool, id: Uuid) -> Result<Vec<Value>, ApiError> {
    Ok(sqlx::query_scalar("SELECT canonical_payload FROM recorder.recorded_events WHERE correlation_id=$1 ORDER BY append_sequence")
        .bind(id).fetch_all(pool).await?)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Correlation {
    correlation_id: Uuid,
    event_count: i64,
    started_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

struct ApiError(StatusCode, String);
impl ApiError {
    fn bad(message: String) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, message)
    }
}
impl From<sqlx::Error> for ApiError {
    fn from(value: sqlx::Error) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, value.to_string())
    }
}
impl From<serde_json::Error> for ApiError {
    fn from(value: serde_json::Error) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, value.to_string())
    }
}
impl axum::response::IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}
