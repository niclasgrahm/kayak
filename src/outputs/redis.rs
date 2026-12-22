use anyhow::Context;
use kayak_core::config::RedisOutputConfig;
use std::sync::Arc;
use std::time::Instant;

use crate::{
    BuildCtx,
    backoff::Gate,
    inputs::MessageBatch,
    outputs::{BuildOutput, OutputDestination},
    secrets::Resolved,
};

/// How many messages are sent before waiting for redis to answer.
///
/// Bounded because the client gives a whole pipeline the time it gives a single
/// command to be answered, which a batch of any size at all could outlast.
const MAX_PIPELINED: usize = 500;

impl BuildOutput for RedisOutputConfig {
    fn build(self, ctx: &mut BuildCtx) -> anyhow::Result<Box<dyn OutputDestination>> {
        let server = ctx
            .redis_connection(&self.connection)
            .context("the redis output cannot be built")?;
        Ok(Box::new(RedisOutput {
            url: ctx.resolve(&server.url).with_context(|| {
                format!(
                    "failed to resolve secrets in the url of connection '{}'",
                    self.connection
                )
            })?,
            channel: self.channel,
            connection: None,
            gate: Gate::new(),
        }))
    }
}

pub struct RedisOutput {
    url: Resolved,
    channel: String,
    connection: Option<::redis::aio::MultiplexedConnection>,
    /// Paces reconnect attempts after the connection is lost — see `emit`.
    /// `init` never consults it, and does not need to: an
    /// output that can't reach its output at startup is retried by the run
    /// loop instead, on this same schedule — see
    /// `PipelineRuntime::init_outputs`.
    gate: Gate,
}

impl RedisOutput {
    async fn connect(&self) -> anyhow::Result<::redis::aio::MultiplexedConnection> {
        let client = ::redis::Client::open(self.url.expose())
            .with_context(|| format!("failed to build a redis client for {}", self.url))?;
        client
            .get_multiplexed_async_connection()
            .await
            .with_context(|| format!("failed to connect to redis at {}", self.url))
    }
}

#[async_trait::async_trait]
impl OutputDestination for RedisOutput {
    async fn emit(&mut self, message_batch: Arc<MessageBatch>) -> anyhow::Result<()> {
        if self.connection.is_none() {
            // Once a connection has failed, a reconnect is only attempted
            // once the backoff window has passed — otherwise a downed redis
            // server gets a fresh dial on every single batch, at whatever
            // rate the pipeline produces them, which is the "reconnect
            // storm" this exists to prevent.
            let now = Instant::now();
            if !self.gate.ready(now) {
                anyhow::bail!(
                    "redis output at {} is still unreachable; not retrying yet",
                    self.url
                );
            }
            match self.connect().await {
                Ok(connection) => {
                    self.gate.record_success();
                    self.connection = Some(connection);
                }
                Err(e) => {
                    self.gate.record_failure(now);
                    return Err(e);
                }
            }
        }
        let connection = self.connection.as_mut().ok_or_else(|| {
            anyhow::anyhow!("redis output is not connected; init() was not called")
        })?;

        for messages in message_batch.chunks(MAX_PIPELINED) {
            let mut publishes = ::redis::pipe();
            for message in messages {
                let payload =
                    serde_json::to_vec(message).context("failed to serialize message for redis")?;
                publishes.publish(self.channel.as_str(), payload).ignore();
            }
            if let Err(e) = publishes
                .exec_async(connection)
                .await
                .with_context(|| format!("failed to publish to redis channel '{}'", self.channel))
            {
                // dropping the connection here means the next `emit` re-dials
                // through the same gated path rather than trusting a
                // connection that has been failing to publish.
                self.connection = None;
                self.gate.record_failure(Instant::now());
                return Err(e);
            }
        }
        self.gate.record_success();
        Ok(())
    }

    async fn init(&mut self) -> anyhow::Result<()> {
        self.connection = Some(self.connect().await?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_PIPELINED, RedisOutput};
    use crate::{backoff::Gate, outputs::OutputDestination, testing::batch};
    use anyhow::{Context, Result};
    use serde_json::json;
    use std::time::Duration;
    use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    /// One command as redis is sent it: an array of length-prefixed strings.
    async fn command(from: &mut (impl AsyncBufRead + Unpin)) -> Result<Vec<String>> {
        async fn length(from: &mut (impl AsyncBufRead + Unpin)) -> Result<usize> {
            let mut line = String::new();
            from.read_line(&mut line).await?;
            Ok(line.trim_start_matches(['*', '$']).trim_end().parse()?)
        }
        let mut words = Vec::new();
        for _ in 0..length(from).await? {
            let mut word = vec![0; length(from).await? + 2];
            from.read_exact(&mut word).await?;
            word.truncate(word.len() - 2);
            words.push(String::from_utf8(word)?);
        }
        Ok(words)
    }

    /// A redis that keeps its answers back until it has been sent `expected`
    /// messages, or as many as are sent before one answer is due. Returns the
    /// messages in the order they came.
    async fn withholding_redis(listener: TcpListener, expected: usize) -> Result<Vec<String>> {
        let (mut stream, _) = listener.accept().await?;
        let (read, mut write) = stream.split();
        let mut read = BufReader::new(read);
        let mut published = Vec::new();
        let mut owed = 0;
        while published.len() < expected {
            let words = command(&mut read).await?;
            if words[0] != "PUBLISH" {
                write.write_all(b"+OK\r\n").await?;
                continue;
            }
            assert_eq!(words[1], "events");
            published.push(words[2].clone());
            owed += 1;
            if owed == MAX_PIPELINED || published.len() == expected {
                write.write_all(":1\r\n".repeat(owed).as_bytes()).await?;
                owed = 0;
            }
        }
        // the client may still be reading the last of it
        let _ = read.read_u8().await;
        Ok(published)
    }

    async fn publish(messages: usize) -> Result<Vec<String>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("redis://{}", listener.local_addr()?);
        let redis = tokio::spawn(withholding_redis(listener, messages));
        let mut output = RedisOutput {
            url: crate::secrets::resolve(
                &url.as_str().into(),
                &crate::testing::MapSecretStore::new("test", &[]),
            )?,
            channel: "events".to_string(),
            connection: None,
            gate: Gate::new(),
        };
        output.init().await?;
        output
            .emit(batch((0..messages).map(|n| json!(n)).collect()))
            .await?;
        drop(output);
        tokio::time::timeout(Duration::from_secs(10), redis)
            .await
            .context("redis is still waiting for messages")??
    }

    /// Redis answers nothing here until it has the whole batch, so an output
    /// that waited for each message's answer would never send the second.
    #[tokio::test]
    async fn a_batch_is_sent_without_waiting_for_each_message() -> Result<()> {
        let expected: Vec<String> = (0..50).map(|n| n.to_string()).collect();
        assert_eq!(publish(50).await?, expected);
        Ok(())
    }

    /// A batch past the limit is several round trips, and still in order.
    #[tokio::test]
    async fn a_large_batch_is_sent_in_pieces() -> Result<()> {
        let n = MAX_PIPELINED * 2 + 1;
        let expected: Vec<String> = (0..n).map(|n| n.to_string()).collect();
        assert_eq!(publish(n).await?, expected);
        Ok(())
    }
}
