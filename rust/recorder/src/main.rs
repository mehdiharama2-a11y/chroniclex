use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use futures::StreamExt;
use rdkafka::{
    Message,
    config::ClientConfig,
    consumer::{CommitMode, Consumer, StreamConsumer},
};
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(name = "chroniclex")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Record,
    Verify {
        #[arg(long, default_value = "chronicle.events.v1")]
        topic: String,
        #[arg(long)]
        partition: i32,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let database_url =
        std::env::var("RECORDER_DATABASE_URL").context("RECORDER_DATABASE_URL is required")?;
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await?;
    match cli.command {
        Command::Verify { topic, partition } => {
            let count = chronicle_recorder::verify_partition(&pool, &topic, partition).await?;
            println!("partition {partition}: OK ({count} events)");
        }
        Command::Record => run_recorder(pool).await?,
    }
    Ok(())
}

async fn run_recorder(pool: sqlx::PgPool) -> Result<()> {
    let brokers =
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:19092".into());
    let consumer: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("group.id", "chroniclex-recorder-v1")
            .set("bootstrap.servers", brokers)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()?,
    );
    consumer.subscribe(&["chronicle.events.v1"])?;
    let capacity = std::env::var("RECORDER_CHANNEL_CAPACITY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(128);
    let (sender, mut receiver) = mpsc::channel::<Delivery>(capacity);
    let source = Arc::clone(&consumer);
    let intake = tokio::spawn(async move {
        let mut stream = source.stream();
        while let Some(message) = stream.next().await {
            let message = message?;
            let delivery = Delivery {
                topic: message.topic().to_owned(),
                partition: message.partition(),
                offset: message.offset(),
                payload: message.payload().context("event has no payload")?.to_vec(),
            };
            sender
                .send(delivery)
                .await
                .context("recorder worker stopped")?;
        }
        Ok::<_, anyhow::Error>(())
    });
    while let Some(delivery) = receiver.recv().await {
        chronicle_recorder::record(
            &pool,
            &delivery.topic,
            delivery.partition,
            delivery.offset,
            &delivery.payload,
        )
        .await?;
        consumer.store_offset(&delivery.topic, delivery.partition, delivery.offset + 1)?;
        consumer.commit_consumer_state(CommitMode::Sync)?;
    }
    intake.await??;
    Ok(())
}

struct Delivery {
    topic: String,
    partition: i32,
    offset: i64,
    payload: Vec<u8>,
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn bounded_channel_applies_backpressure() {
        let (sender, _receiver) = tokio::sync::mpsc::channel::<u8>(1);
        sender.try_send(1).unwrap();
        assert!(matches!(
            sender.try_send(2),
            Err(tokio::sync::mpsc::error::TrySendError::Full(2))
        ));
    }
}
