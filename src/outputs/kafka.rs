use crate::{
    BuildCtx,
    backoff::Gate,
    inputs::MessageBatch,
    outputs::{BuildOutput, OutputDestination},
    secrets::Resolved,
};
use anyhow::{Context, Result};
use kayak_core::config::KafkaOutputConfig;
use rdkafka::{
    ClientConfig,
    producer::{DeliveryFuture, FutureProducer, FutureRecord},
    types::RDKafkaErrorCode,
};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long to wait for room in the producer's queue. Long enough to ride out a
/// leader election, short enough that a broker that is simply gone fails the
/// batch rather than parking the pipeline forever.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// How often to look for room when there is nothing to wait on.
const QUEUE_POLL: Duration = Duration::from_millis(50);

impl BuildOutput for KafkaOutputConfig {
    fn build(self, ctx: &mut BuildCtx) -> Result<Box<dyn OutputDestination>> {
        let cluster = ctx
            .kafka_connection(&self.connection)
            .context("the kafka output cannot be built")?;
        Ok(Box::new(KafkaOutput {
            brokers: ctx.resolve(&cluster.brokers).with_context(|| {
                format!(
                    "failed to resolve secrets in the brokers of connection '{}'",
                    self.connection
                )
            })?,
            topic: self.topic,
            producer: None,
            gate: Gate::new(),
        }))
    }
}

pub struct KafkaOutput {
    brokers: Resolved,
    topic: String,
    producer: Option<FutureProducer>,
    /// Paces retries after a send fails.
    ///
    /// Unlike the other outputs there is no client to drop and rebuild here:
    /// `FutureProducer` connects lazily and reconnects to brokers on its own,
    /// so the producer itself is never the thing that's stale. What the gate
    /// guards is the *send* — `producer.send` still does real work against a
    /// broker it believes is down, so without this a downed cluster gets
    /// hammered with one slow, doomed send per batch instead of the same
    /// backoff every other output gets.
    gate: Gate,
}

/// Publish `payloads` in order, and return once the brokers have answered for
/// every one of them.
///
/// Everything is queued before anything is waited for. The producer gathers what
/// is in its queue into one request, so waiting for each record before handing
/// over the next — which is what `FutureProducer::send` invites — makes every
/// request a request of one, and each of them also sits out the producer's
/// `linger.ms` on its own.
///
/// The first failure is what comes back, but only after the rest have been
/// answered for: a batch that is tried again must not overtake its own first
/// attempt.
async fn publish(producer: &FutureProducer, topic: &str, payloads: &[Vec<u8>]) -> Result<()> {
    let mut waiting = VecDeque::with_capacity(payloads.len());
    let mut outcome = Ok(());
    for payload in payloads {
        match enqueue(producer, topic, payload, &mut waiting).await {
            Ok(delivery) => waiting.push_back(delivery),
            Err(e) => {
                outcome = Err(e);
                break;
            }
        }
    }
    for delivery in waiting {
        outcome = outcome.and(answer(delivery).await);
    }
    outcome
}

/// Hand one record to the producer, waiting for room in its queue if there is
/// none. The records already in it are what is in the way, so the oldest of
/// them is what is waited for.
async fn enqueue(
    producer: &FutureProducer,
    topic: &str,
    payload: &[u8],
    waiting: &mut VecDeque<DeliveryFuture>,
) -> Result<DeliveryFuture> {
    let deadline = tokio::time::Instant::now() + SEND_TIMEOUT;
    loop {
        // no key: without one the records round-robin over the partitions,
        // which is the right default when nothing here knows what a
        // partition key would mean for an untyped message
        let record: FutureRecord<'_, (), [u8]> = FutureRecord::to(topic).payload(payload);
        let full = match producer.send_result(record) {
            Ok(delivery) => return Ok(delivery),
            Err((e, _)) if e.rdkafka_error_code() == Some(RDKafkaErrorCode::QueueFull) => e,
            Err((e, _)) => return Err(e.into()),
        };
        match waiting.pop_front() {
            Some(oldest) => tokio::time::timeout_at(deadline, answer(oldest))
                .await
                .map_err(|_| full)??,
            // nothing of this batch is in the queue, so what fills it is from
            // one that was given up on, and there is no handle on those
            None if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(QUEUE_POLL).await;
            }
            None => return Err(full.into()),
        }
    }
}

/// What the brokers said about one record.
async fn answer(delivery: DeliveryFuture) -> Result<()> {
    delivery
        .await
        .context("the producer went away before the record was delivered")?
        .map_err(|(e, _)| e)?;
    Ok(())
}

#[async_trait::async_trait]
impl OutputDestination for KafkaOutput {
    async fn emit(&mut self, message_batch: Arc<MessageBatch>) -> Result<()> {
        // as in the nats and postgres outputs: doing nothing here would look
        // like the records were published
        let producer = self.producer.as_ref().ok_or_else(|| {
            anyhow::anyhow!("kafka output is not connected; init() was not called")
        })?;

        let now = Instant::now();
        if !self.gate.ready(now) {
            anyhow::bail!(
                "kafka output for topic '{}' is still unreachable; not retrying yet",
                self.topic
            );
        }

        let payloads = message_batch
            .iter()
            .map(serde_json::to_vec)
            .collect::<Result<Vec<_>, _>>()
            .context("failed to serialize message for kafka")?;
        if let Err(e) = publish(producer, &self.topic, &payloads).await {
            self.gate.record_failure(now);
            return Err(e)
                .with_context(|| format!("failed to publish to kafka topic '{}'", self.topic));
        }
        self.gate.record_success();
        Ok(())
    }

    async fn init(&mut self) -> Result<()> {
        self.producer = Some(
            ClientConfig::new()
                .set("bootstrap.servers", self.brokers.expose())
                // With several requests on their way at once, one that fails and
                // is sent again lands behind the ones that didn't. One at a time
                // keeps the records in order, and unlike `enable.idempotence`
                // asks for no permission a cluster may not have granted.
                .set("max.in.flight.requests.per.connection", "1")
                .create()
                .with_context(|| {
                    format!("failed to create a kafka producer for {}", self.brokers)
                })?,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{KafkaOutput, publish};
    use crate::{backoff::Gate, outputs::OutputDestination, testing::batch};
    use anyhow::{Context, Result};
    use rdkafka::{
        ClientConfig, Message, TopicPartitionList,
        consumer::{Consumer, StreamConsumer},
        mocking::MockCluster,
        producer::{DefaultProducerContext, FutureProducer},
        types::{RDKafkaApiKey, RDKafkaRespErr},
    };
    use serde_json::{Value, json};
    use std::time::Duration;

    const TOPIC: &str = "events";

    /// librdkafka's own in-process broker, with one partition so that order
    /// means something.
    fn cluster() -> Result<MockCluster<'static, DefaultProducerContext>> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic(TOPIC, 1, 1)?;
        Ok(cluster)
    }

    async fn output(brokers: String) -> Result<KafkaOutput> {
        let mut output = KafkaOutput {
            brokers: crate::secrets::resolve(
                &brokers.as_str().into(),
                &crate::testing::MapSecretStore::new("test", &[]),
            )?,
            topic: TOPIC.to_string(),
            producer: None,
            gate: Gate::new(),
        };
        output.init().await?;
        Ok(output)
    }

    /// The first `n` records on the topic, as the broker has them.
    async fn records(brokers: &str, n: usize) -> Result<Vec<Value>> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "test")
            .create()?;
        let mut from = TopicPartitionList::new();
        from.add_partition_offset(TOPIC, 0, rdkafka::Offset::Beginning)?;
        consumer.assign(&from)?;
        let mut found = Vec::with_capacity(n);
        while found.len() < n {
            let record = tokio::time::timeout(Duration::from_secs(20), consumer.recv())
                .await
                .with_context(|| format!("only {} of {n} records arrived", found.len()))??;
            found.push(serde_json::from_slice(record.payload().unwrap_or_default())?);
        }
        Ok(found)
    }

    /// A batch shares its round trips. The broker here takes half a second to
    /// answer, so a request per message would be twenty of them end to end.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_is_not_a_round_trip_per_message() -> Result<()> {
        let cluster = cluster()?;
        let mut output = output(cluster.bootstrap_servers()).await?;
        // the first send also looks the topic up; that is not what is measured
        output.emit(batch(vec![json!(0)])).await?;
        cluster.broker_round_trip_time(1, Duration::from_millis(500))?;

        let sent: Vec<Value> = (1..=40).map(|n| json!(n)).collect();
        tokio::time::timeout(Duration::from_secs(10), output.emit(batch(sent.clone())))
            .await
            .context("forty messages waited for each other")??;

        cluster.broker_round_trip_time(1, Duration::ZERO)?;
        let found = records(&cluster.bootstrap_servers(), 41).await?;
        assert_eq!(found[1..], sent, "in the order they were in the batch");
        Ok(())
    }

    /// A batch bigger than the producer's queue goes through it a piece at a
    /// time, still in order, rather than failing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_wider_than_the_queue_waits_for_room() -> Result<()> {
        let cluster = cluster()?;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("max.in.flight.requests.per.connection", "1")
            .set("queue.buffering.max.messages", "3")
            .create()?;
        let payloads: Vec<Vec<u8>> = (0..20).map(|n: u32| n.to_string().into_bytes()).collect();
        publish(&producer, TOPIC, &payloads).await?;

        let found = records(&cluster.bootstrap_servers(), 20).await?;
        assert_eq!(found, (0..20).map(|n| json!(n)).collect::<Vec<_>>());
        Ok(())
    }

    /// A record the broker refuses fails the batch it was in, and the output
    /// backs off like any other that can't deliver.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_record_fails_the_batch() -> Result<()> {
        let cluster = cluster()?;
        let mut output = output(cluster.bootstrap_servers()).await?;
        output.emit(batch(vec![json!(0)])).await?;
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
        );

        let Err(refused) = output.emit(batch(vec![json!(1), json!(2)])).await else {
            panic!("the broker refused the request");
        };
        assert!(format!("{refused:#}").contains("topic 'events'"), "{refused:#}");
        let Err(gated) = output.emit(batch(vec![json!(3)])).await else {
            panic!("the output should be backing off");
        };
        assert!(gated.to_string().contains("not retrying yet"), "{gated:#}");
        Ok(())
    }
}
