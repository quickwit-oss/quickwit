// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use magnetar::proto::pb::command_subscribe::SubType;
use magnetar::proto::{IncomingMessage, TokenAuth};
use magnetar::runtime_tokio::{ClientError, Consumer};
use magnetar::{HandleState, MessageId, PulsarClient, SupervisorConfig};
use magnetar_auth_oauth2::{ClientCredentialsFlow, Credentials};
use quickwit_actors::{ActorExitStatus, Mailbox};
use quickwit_config::{PulsarSourceAuth, PulsarSourceParams};
use quickwit_metastore::checkpoint::{PartitionId, SourceCheckpoint};
use quickwit_proto::metastore::SourceType;
use quickwit_proto::types::{IndexUid, Position};
use serde::Deserialize;
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tracing::{debug, info, warn};
use url::Url;

use crate::actors::DocProcessor;
use crate::source::{
    BATCH_NUM_BYTES_LIMIT, BatchBuilder, EMIT_BATCHES_TIMEOUT, Source, SourceContext,
    SourceRuntime, TypedSourceFactory,
};

/// How often the source looks at the state of each partition consumer. A
/// consumer that is detached keeps `receive()` pending: reading its state is
/// the only way to tell a partition nobody reads from an idle one.
const HEALTH_CHECK_PERIOD: Duration = Duration::from_secs(10);

/// How often a partition that stays detached from its broker is reported.
const DETACHED_PARTITION_WARN_PERIOD: Duration = Duration::from_secs(60);

/// Deadline for closing the consumers in the finalize of the source.
/// `Consumer::close()` awaits a broker response, and runs inside
/// `ActorHandle::kill().await`, which the indexing service awaits while
/// applying an indexing plan — left unbounded, one silent broker wedges every
/// pipeline shutdown/spawn on the node for good.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// Messages the partition consumers may hand over ahead of the source. Small
/// on purpose: each consumer already holds its own receiver queue, and a full
/// channel is what stops it from asking its broker for more.
const MESSAGE_CHANNEL_CAPACITY: usize = 64;

/// How often the OAuth2 token is checked for renewal. The client reads the
/// cached token on each (re)connection and never renews it by itself.
const OAUTH2_REFRESH_PERIOD: Duration = Duration::from_secs(10);

/// Deadline for a request to the OAuth2 issuer. An issuer that accepts a
/// connection and never answers must not hold the renewal of the token back
/// until the token expires.
const OAUTH2_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub struct PulsarSourceFactory;

#[async_trait]
impl TypedSourceFactory for PulsarSourceFactory {
    type Source = PulsarSource;
    type Params = PulsarSourceParams;

    async fn typed_create_source(
        source_runtime: SourceRuntime,
        source_params: PulsarSourceParams,
    ) -> anyhow::Result<Self::Source> {
        PulsarSource::try_new(source_runtime, source_params).await
    }
}

#[derive(Default, Debug)]
pub struct PulsarSourceState {
    /// Number of bytes processed by the source.
    pub num_bytes_processed: u64,
    /// Number of messages processed by the source (including invalid messages).
    pub num_messages_processed: u64,
    /// Number of invalid messages, i.e., that were empty or could not be parsed.
    pub num_invalid_messages: u64,
    /// The number of messages that were skipped due to the message being older
    /// than the current checkpoint position
    pub num_skipped_messages: u64,
}

pub struct PulsarSource {
    source_runtime: SourceRuntime,
    source_params: PulsarSourceParams,
    partition_consumers: PartitionConsumers,
    subscription_name: String,
    current_positions: BTreeMap<PartitionId, Position>,
    // Last time the state of the partition consumers was read (see
    // [`HEALTH_CHECK_PERIOD`]).
    last_health_check_at: Instant,
    state: PulsarSourceState,
}

impl fmt::Debug for PulsarSource {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("PulsarSource")
            .field("index_uid", self.source_runtime.index_uid())
            .field("source_id", &self.source_runtime.source_id())
            .field("subscription_name", &self.subscription_name)
            .field("topics", &self.source_params.topics.join(", "))
            .finish()
    }
}

impl PulsarSource {
    pub async fn try_new(
        source_runtime: SourceRuntime,
        source_params: PulsarSourceParams,
    ) -> anyhow::Result<Self> {
        let subscription_name =
            subscription_name(source_runtime.index_uid(), source_runtime.source_id());
        info!(
            index_id=%source_runtime.index_id(),
            source_id=%source_runtime.source_id(),
            topics=?source_params.topics,
            subscription_name=%subscription_name,
            "Create Pulsar source."
        );
        let pulsar = connect_pulsar(&source_params).await?;
        let checkpoint = source_runtime.fetch_checkpoint().await?;

        // Current positions are built mapping the topic ID to the last-saved
        // message ID, pulsar ensures these topics (and topic partitions) are
        // unique so that we don't inadvertently clash.
        let partition_topics = partition_topics(pulsar.client(), &source_params.topics).await?;
        let mut current_positions = BTreeMap::new();
        for partition_topic in &partition_topics {
            let partition_id = PartitionId::from(partition_topic.as_str());
            let position_opt = checkpoint.position_for_partition(&partition_id).cloned();

            if let Some(position) = position_opt {
                current_positions.insert(partition_id, position);
            }
        }
        let partition_consumers = PartitionConsumers::subscribe(
            pulsar,
            partition_topics,
            &subscription_name,
            &source_params.consumer_name,
            &current_positions,
        )
        .await?;

        Ok(Self {
            source_runtime,
            source_params,
            partition_consumers,
            subscription_name,
            current_positions,
            last_health_check_at: Instant::now(),
            state: PulsarSourceState::default(),
        })
    }

    fn process_message(
        &mut self,
        topic: &str,
        message: IncomingMessage,
        batch: &mut BatchBuilder,
    ) -> anyhow::Result<()> {
        let current_position = msg_id_to_position(&message.message_id);
        self.add_doc_to_batch(topic, current_position, message.payload, batch)
    }

    fn add_doc_to_batch(
        &mut self,
        topic: &str,
        msg_position: Position,
        doc: Bytes,
        batch: &mut BatchBuilder,
    ) -> anyhow::Result<()> {
        if doc.is_empty() {
            warn!("message received from queue was empty");
            self.state.num_invalid_messages += 1;
            return Ok(());
        }

        let partition = PartitionId::from(topic);
        let num_bytes = doc.len() as u64;

        if let Some(current_position) = self.current_positions.get(&partition) {
            // We skip messages older or equal to the current recorded position.
            // This is because Pulsar may replay messages which have not yet been acknowledged but
            // are in the process of being published, this can occur in situations like pulsar
            // re-balancing topic partitions if a node leaves, node failure, etc...
            if &msg_position <= current_position {
                self.state.num_skipped_messages += 1;
                return Ok(());
            }
        }

        let current_position = self
            .current_positions
            .insert(partition.clone(), msg_position.clone())
            .unwrap_or(Position::Beginning);

        batch
            .checkpoint_delta
            .record_partition_delta(partition, current_position, msg_position)
            .context("failed to record partition delta")?;
        batch.add_doc(doc);

        self.state.num_bytes_processed += num_bytes;
        self.state.num_messages_processed += 1;

        Ok(())
    }

    fn ack_messages(&mut self, checkpoint: SourceCheckpoint) {
        debug!(ckpt = ?checkpoint, "truncating message queue");
        for (partition, position) in checkpoint.iter() {
            if let Some(message_id) = msg_id_from_position(&position) {
                self.partition_consumers
                    .ack_cumulative(&partition, message_id);
            }
        }
    }
}

#[async_trait]
impl Source for PulsarSource {
    async fn emit_batches(
        &mut self,
        doc_processor_mailbox: &Mailbox<DocProcessor>,
        ctx: &SourceContext,
    ) -> Result<Duration, ActorExitStatus> {
        let now = Instant::now();
        let mut batch_builder = BatchBuilder::new(SourceType::Pulsar);
        let deadline = time::sleep(*EMIT_BATCHES_TIMEOUT);
        tokio::pin!(deadline);

        loop {
            tokio::select! {
                received = self.partition_consumers.receive() => {
                    let (topic, message) = received.map_err(ActorExitStatus::from)?;

                    self.process_message(&topic, message, &mut batch_builder).map_err(ActorExitStatus::from)?;

                    if batch_builder.num_bytes >= BATCH_NUM_BYTES_LIMIT {
                        break;
                    }
                }
                _ = &mut deadline => {
                    break;
                }
            }
            ctx.record_progress();
        }

        if !batch_builder.checkpoint_delta.is_empty() {
            debug!(
                num_docs=%batch_builder.docs.len(),
                num_bytes=%batch_builder.num_bytes,
                num_millis=%now.elapsed().as_millis(),
                "sending doc batch to indexer"
            );
            let message = batch_builder.build();
            ctx.send_message(doc_processor_mailbox, message).await?;
        }
        if self.last_health_check_at.elapsed() >= HEALTH_CHECK_PERIOD {
            // Whether messages flow or not: the other partitions keep the
            // source busy while one of them is read by nobody.
            self.partition_consumers
                .check_health()
                .map_err(ActorExitStatus::from)?;
            self.last_health_check_at = Instant::now();
        }
        Ok(Duration::default())
    }

    async fn suggest_truncate(
        &mut self,
        checkpoint: SourceCheckpoint,
        _ctx: &SourceContext,
    ) -> anyhow::Result<()> {
        self.ack_messages(checkpoint);
        Ok(())
    }

    fn name(&self) -> String {
        format!("{self:?}")
    }

    async fn finalize(
        &mut self,
        _exit_status: &ActorExitStatus,
        _ctx: &SourceContext,
    ) -> anyhow::Result<()> {
        // Best effort: the brokers reap the consumers of a client that goes
        // away, whereas a source that hangs here holds its pipeline back.
        if time::timeout(CLOSE_TIMEOUT, self.partition_consumers.close())
            .await
            .is_err()
        {
            warn!("closing pulsar consumers timed out");
        }
        Ok(())
    }

    fn observable_state(&self) -> JsonValue {
        json!({
            "index_id": self.source_runtime.index_id(),
            "source_id": self.source_runtime.source_id(),
            "topics": self.source_params.topics,
            "subscription_name": self.subscription_name,
            "consumer_name": self.source_params.consumer_name,
            "partitions": self.partition_consumers.observable_state(),
            "num_bytes_processed": self.state.num_bytes_processed,
            "num_messages_processed": self.state.num_messages_processed,
            "num_invalid_messages": self.state.num_invalid_messages,
        })
    }
}

/// A message and the partition topic it was read from, or why reading that
/// partition failed.
type ReceivedMessage = (Arc<str>, Result<IncomingMessage, ClientError>);

/// A background task that stops with the value that owns it.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct PartitionConsumer {
    consumer: Consumer,
    // Hands the messages of the partition over to the source.
    _forwarder: AbortOnDrop,
    // Last time this partition was reported as detached from its broker.
    last_detached_warning_at: Option<Instant>,
}

/// One consumer per topic partition, all on the subscription of the source.
///
/// The source holds the consumer of each partition, not a multi-topics
/// consumer, for two reasons. A partition whose consumer is lost for good has
/// to stop the source, and a multi-topics consumer keeps serving the other
/// partitions without a word. And only the consumer of a partition can be
/// sought to the checkpoint of that partition alone.
struct PartitionConsumers {
    // `None` once closed.
    connection: Option<PulsarConnection>,
    consumers: BTreeMap<Arc<str>, PartitionConsumer>,
    messages_rx: mpsc::Receiver<ReceivedMessage>,
}

impl PartitionConsumers {
    /// Subscribes to every partition topic, then moves the partitions that have
    /// a checkpoint to it.
    #[tracing::instrument(name = "pulsar-consumer", skip(connection, current_positions))]
    async fn subscribe(
        connection: PulsarConnection,
        partition_topics: Vec<String>,
        subscription_name: &str,
        consumer_name: &str,
        current_positions: &BTreeMap<PartitionId, Position>,
    ) -> anyhow::Result<Self> {
        let client = connection.client();
        let consumers: Vec<Consumer> =
            try_join_all(partition_topics.iter().map(|partition_topic| async move {
                client
                    .consumer(partition_topic.as_str())
                    .name(consumer_name)
                    .subscription(subscription_name)
                    .subscription_type(SubType::Failover)
                    .subscribe()
                    .await
                    .with_context(|| format!("failed to subscribe to `{partition_topic}`"))
            }))
            .await?;

        info!(positions = ?current_positions, "seeking to last checkpoint positions");
        let seeks =
            partition_topics
                .iter()
                .zip(&consumers)
                .filter_map(|(partition_topic, consumer)| {
                    let partition_id = PartitionId::from(partition_topic.as_str());
                    let message_id = msg_id_from_position(current_positions.get(&partition_id)?)?;
                    Some(async move {
                        consumer
                            .seek_to_message(message_id)
                            .await
                            .with_context(|| format!("failed to seek `{partition_topic}`"))
                    })
                });
        try_join_all(seeks).await?;

        let (messages_tx, messages_rx) = mpsc::channel(MESSAGE_CHANNEL_CAPACITY);
        let consumers = partition_topics
            .into_iter()
            .zip(consumers)
            .map(|(partition_topic, consumer)| {
                let partition_topic: Arc<str> = Arc::from(partition_topic);
                let forwarder = tokio::spawn(forward_messages(
                    partition_topic.clone(),
                    consumer.clone(),
                    messages_tx.clone(),
                ));
                let partition_consumer = PartitionConsumer {
                    consumer,
                    _forwarder: AbortOnDrop(forwarder),
                    last_detached_warning_at: None,
                };
                (partition_topic, partition_consumer)
            })
            .collect();

        Ok(Self {
            connection: Some(connection),
            consumers,
            messages_rx,
        })
    }

    /// The next message of any partition, with the partition topic it was read
    /// from. Fails when a partition cannot be read any more. Dropping the future
    /// loses no message.
    async fn receive(&mut self) -> anyhow::Result<(Arc<str>, IncomingMessage)> {
        let (partition_topic, result) = self
            .messages_rx
            .recv()
            .await
            .context("pulsar consumers are closed")?;
        let message = result
            .with_context(|| format!("failed to receive a message from `{partition_topic}`"))?;
        Ok((partition_topic, message))
    }

    /// Acknowledges every message of a partition up to the given one. The
    /// acknowledgement is handed to the client and sent without waiting for the
    /// broker: the source loop must not wait on a broker that does not answer,
    /// and the next acknowledgement of the partition covers this one. A
    /// partition this source does not read is left alone: a checkpoint keeps the
    /// partitions of the topics a source no longer lists.
    fn ack_cumulative(&self, partition_id: &PartitionId, message_id: MessageId) {
        if let Some(partition_consumer) = self.consumers.get(partition_id.0.as_str()) {
            partition_consumer
                .consumer
                .ack_grouped_cumulative(message_id);
        }
    }

    /// Fails when the consumer of a partition is lost for good: nothing but a
    /// new source reads that partition again. A consumer detached from its
    /// broker re-attaches by itself for as long as it takes, so it is reported
    /// and left to it.
    fn check_health(&mut self) -> anyhow::Result<()> {
        for (partition_topic, partition_consumer) in &mut self.consumers {
            match partition_consumer.consumer.state() {
                HandleState::Ready => partition_consumer.last_detached_warning_at = None,
                HandleState::Reattaching {
                    attempts,
                    last_error,
                } => {
                    let warning_due = match partition_consumer.last_detached_warning_at {
                        Some(warned_at) => warned_at.elapsed() >= DETACHED_PARTITION_WARN_PERIOD,
                        None => true,
                    };
                    if warning_due {
                        warn!(
                            topic=%partition_topic,
                            attempts,
                            ?last_error,
                            "pulsar consumer is detached from its broker and re-attaching"
                        );
                        partition_consumer.last_detached_warning_at = Some(Instant::now());
                    }
                }
                state @ (HandleState::Terminated(_) | HandleState::Closed) => {
                    bail!("pulsar consumer of `{partition_topic}` is lost: {state:?}");
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The state of the consumer of each partition.
    fn observable_state(&self) -> JsonValue {
        let partitions: JsonMap<String, JsonValue> = self
            .consumers
            .iter()
            .map(|(partition_topic, partition_consumer)| {
                let state = match partition_consumer.consumer.state() {
                    HandleState::Ready => "ready",
                    HandleState::Reattaching { .. } => "reattaching",
                    HandleState::Terminated(_) => "terminated",
                    HandleState::Closed => "closed",
                    _ => "unknown",
                };
                (partition_topic.to_string(), JsonValue::from(state))
            })
            .collect();
        JsonValue::Object(partitions)
    }

    /// Closes the consumers, then the client. Waits for the brokers to answer:
    /// the caller bounds it.
    async fn close(&mut self) {
        let consumers = std::mem::take(&mut self.consumers);
        let closes =
            consumers
                .into_iter()
                .map(|(partition_topic, partition_consumer)| async move {
                    let PartitionConsumer {
                        consumer,
                        _forwarder,
                        ..
                    } = partition_consumer;
                    drop(_forwarder);
                    if let Err(error) = consumer.close().await {
                        warn!(topic=%partition_topic, %error, "failed to close pulsar consumer");
                    }
                });
        join_all(closes).await;
        if let Some(connection) = self.connection.take() {
            connection.close().await;
        }
    }
}

/// Hands the messages of a partition over to the source, until the source goes
/// away or reading fails. The source stops on a failure, so the task ends with
/// it: nothing is read past a message that was not handed over.
async fn forward_messages(
    partition_topic: Arc<str>,
    consumer: Consumer,
    messages_tx: mpsc::Sender<ReceivedMessage>,
) {
    loop {
        let result = consumer.receive().await;
        let failed = result.is_err();
        let source_gone = messages_tx
            .send((partition_topic.clone(), result))
            .await
            .is_err();
        if failed || source_gone {
            return;
        }
    }
}

/// The topics to subscribe to: a partitioned topic is read through one topic
/// per partition, named `<topic>-partition-<n>`, and any other topic as it is.
/// These names are the partition IDs of the source checkpoint.
async fn partition_topics(client: &PulsarClient, topics: &[String]) -> anyhow::Result<Vec<String>> {
    let mut partition_topics = Vec::new();
    for topic in topics {
        let num_partitions = client
            .partitions_for_topic(topic)
            .await
            .with_context(|| format!("failed to look up the partitions of `{topic}`"))?;
        if num_partitions == 0 {
            partition_topics.push(topic.clone());
            continue;
        }
        partition_topics
            .extend((0..num_partitions).map(|partition| format!("{topic}-partition-{partition}")));
    }
    Ok(partition_topics)
}

fn msg_id_to_position(msg: &MessageId) -> Position {
    // The order of these fields are important as they affect the sorting
    // of the checkpoint positions.
    //
    // The key parts of the ID used for ordering are:
    // - The ledger ID which is a sequentially increasing ID.
    // - The entry ID the unique ID of the message within the ledger.
    // - The batch position for the current chunk of messages.
    //
    // The remaining keys are not required for sorting but are required
    // in order to re-construct the message ID in order to send back to pulsar.
    // The ledger_id, entry_id and the batch_index form a unique composite key which will
    // prevent the remaining parts of the ID from interfering with the sorting.
    let position_str = format!(
        "{:0>20},{:0>20},{},{},{}",
        msg.ledger_id,
        msg.entry_id,
        optional_id_part(msg.batch_index),
        optional_id_part(msg.partition),
        // The last part is the size of the batch. It is left empty: the positions
        // committed so far have none, and the position of a message must read the
        // same whichever client read the message, or the message at the checkpoint
        // is taken for a new one and indexed twice.
        "",
    );

    Position::from(position_str)
}

/// A part of a message ID that the message may not have: `-1` stands for
/// "none" in a [`MessageId`] and is written as an empty string in a position.
fn optional_id_part(value: i32) -> String {
    if value < 0 {
        return String::new();
    }
    format!("{value:010}")
}

fn msg_id_from_position(position: &Position) -> Option<MessageId> {
    let Position::Offset(offset) = position else {
        return None;
    };
    let mut parts = offset.as_str().split(',');

    let ledger_id = parts.next()?.parse::<u64>().ok()?;
    let entry_id = parts.next()?.parse::<u64>().ok()?;
    let batch_index = parts.next()?.parse::<i32>().unwrap_or(-1);
    let partition = parts.next()?.parse::<i32>().unwrap_or(-1);
    let batch_size = parts.next()?.parse::<i32>().unwrap_or(-1);

    Some(MessageId {
        ledger_id,
        entry_id,
        partition,
        batch_index,
        batch_size,
    })
}

/// A Pulsar client and what keeps it usable.
struct PulsarConnection {
    // `None` once closed.
    client: Option<PulsarClient>,
    // Renews the OAuth2 token for as long as the client is used.
    _oauth2_refresher: Option<AbortOnDrop>,
}

impl PulsarConnection {
    fn client(&self) -> &PulsarClient {
        self.client
            .as_ref()
            .expect("the client should be there until the connection is closed")
    }

    /// Closes the connections of the client and waits for them.
    async fn close(mut self) {
        if let Some(client) = self.client.take() {
            client.close().await;
        }
    }
}

impl Drop for PulsarConnection {
    /// A client that is only dropped keeps its connections, and reconnects
    /// them for ever: a source that fails while it is set up, or whose finalize
    /// times out, must not leave one behind each time its pipeline is spawned.
    fn drop(&mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(client.close());
        }
    }
}

async fn connect_pulsar(params: &PulsarSourceParams) -> anyhow::Result<PulsarConnection> {
    let mut builder = PulsarClient::builder()
        .service_url(params.address.as_str())
        // Without it the client gives up on the first transport error. With it,
        // the client reconnects for as long as it takes and re-attaches its
        // consumers by itself.
        .enable_reconnect(SupervisorConfig::default());
    let mut oauth2_refresher = None;

    match params.authentication.clone() {
        None => {}
        Some(PulsarSourceAuth::Token(token)) => {
            builder = builder.auth(Arc::new(TokenAuth::from_string(token)));
        }
        Some(PulsarSourceAuth::Oauth2 {
            issuer_url,
            credentials_url,
            audience,
            scope,
        }) => {
            let flow = Arc::new(oauth2_flow(&issuer_url, &credentials_url, audience, scope).await?);
            // The client reads the cached token when it connects.
            time::timeout(OAUTH2_REQUEST_TIMEOUT, flow.ensure_fresh())
                .await
                .context("fetching the OAuth2 token timed out")?
                .context("failed to fetch the OAuth2 token")?;
            oauth2_refresher = Some(AbortOnDrop(tokio::spawn(refresh_oauth2_token(
                flow.clone(),
            ))));
            builder = builder.auth(flow);
        }
    }
    let client = builder.build().await?;
    Ok(PulsarConnection {
        client: Some(client),
        _oauth2_refresher: oauth2_refresher,
    })
}

async fn oauth2_flow(
    issuer_url: &str,
    credentials_url: &str,
    audience_opt: Option<String>,
    scope_opt: Option<String>,
) -> anyhow::Result<ClientCredentialsFlow> {
    let credentials = oauth2_credentials(credentials_url).await?;
    let issuer_url = Url::parse(issuer_url).context("invalid OAuth2 issuer URL")?;
    let token_endpoint = oauth2_token_endpoint(&issuer_url).await?;
    let mut builder = ClientCredentialsFlow::builder()
        .issuer_url(issuer_url)
        .token_endpoint(token_endpoint)
        .credentials(credentials);
    if let Some(audience) = audience_opt {
        builder = builder.audience(audience);
    }
    if let Some(scope) = scope_opt {
        builder = builder.scope(scope);
    }
    builder.build().context("invalid OAuth2 parameters")
}

/// What an OAuth2 issuer publishes about itself (OpenID Connect discovery).
#[derive(Deserialize)]
struct OidcConfiguration {
    token_endpoint: String,
}

/// Asks the issuer where tokens are requested. The client would otherwise
/// assume the layout of one identity provider.
async fn oauth2_token_endpoint(issuer_url: &Url) -> anyhow::Result<Url> {
    let discovery_url = format!(
        "{}/.well-known/openid-configuration",
        issuer_url.as_str().trim_end_matches('/')
    );
    let configuration: OidcConfiguration = reqwest::Client::new()
        .get(&discovery_url)
        .timeout(OAUTH2_REQUEST_TIMEOUT)
        .send()
        .await
        .and_then(|response| response.error_for_status())
        .with_context(|| format!("failed to fetch `{discovery_url}`"))?
        .json()
        .await
        .with_context(|| format!("failed to parse `{discovery_url}`"))?;
    Url::parse(&configuration.token_endpoint).context("invalid OAuth2 token endpoint")
}

/// The key file of an OAuth2 client, as Pulsar clients read it.
#[derive(Deserialize)]
struct OAuth2KeyFile {
    client_id: String,
    client_secret: String,
}

/// Reads the key file that `credentials_url` holds (`data:` URL) or points to
/// (`file:` URL).
async fn oauth2_credentials(credentials_url: &str) -> anyhow::Result<Credentials> {
    let key_file_content = match credentials_url.strip_prefix("data:") {
        Some(data) => oauth2_key_file_from_data_url(data)?,
        None => {
            let credentials_url =
                Url::parse(credentials_url).context("invalid OAuth2 credentials URL")?;
            if credentials_url.scheme() != "file" {
                bail!(
                    "unsupported OAuth2 credentials URL scheme `{}`: `file` and `data` are \
                     supported",
                    credentials_url.scheme()
                );
            }
            let key_file_path = credentials_url
                .to_file_path()
                .map_err(|_| anyhow!("invalid OAuth2 credentials file URL"))?;
            tokio::fs::read(&key_file_path).await.with_context(|| {
                format!(
                    "failed to read the OAuth2 credentials file `{}`",
                    key_file_path.display()
                )
            })?
        }
    };
    let key_file: OAuth2KeyFile = serde_json::from_slice(&key_file_content)
        .context("failed to parse the OAuth2 credentials")?;
    Ok(Credentials::KeyFile {
        client_id: key_file.client_id,
        client_secret: key_file.client_secret,
    })
}

/// The content of a `data:` URL, without its scheme: `<media type>[;base64],<data>`.
fn oauth2_key_file_from_data_url(data_url: &str) -> anyhow::Result<Vec<u8>> {
    let (header, data) = data_url
        .split_once(',')
        .context("invalid OAuth2 credentials data URL")?;
    if !header.ends_with(";base64") {
        return Ok(data.as_bytes().to_vec());
    }
    BASE64_STANDARD
        .decode(data)
        .context("invalid base64 in the OAuth2 credentials data URL")
}

/// Keeps the cached OAuth2 token valid: the client reads it on each connection
/// and does not renew it.
async fn refresh_oauth2_token(flow: Arc<ClientCredentialsFlow>) {
    let mut interval = time::interval(OAUTH2_REFRESH_PERIOD);
    loop {
        interval.tick().await;
        match time::timeout(OAUTH2_REQUEST_TIMEOUT, flow.ensure_fresh()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(%error, "failed to renew the OAuth2 token"),
            Err(_) => warn!("renewing the OAuth2 token timed out"),
        }
    }
}

/// Checks whether we can establish a connection to the pulsar broker.
pub(crate) async fn check_connectivity(params: &PulsarSourceParams) -> anyhow::Result<()> {
    let connection = connect_pulsar(params).await?;
    connection.close().await;
    Ok(())
}

fn subscription_name(index_uid: &IndexUid, source_id: &str) -> String {
    format!("quickwit-{index_uid}-{source_id}")
}

#[cfg(test)]
mod tests {
    use magnetar::MessageId;
    use quickwit_proto::types::Position;

    use super::{
        msg_id_from_position, msg_id_to_position, oauth2_credentials, oauth2_key_file_from_data_url,
    };

    #[test]
    fn test_position_serialization() {
        // The position of a message has no batch size, whatever its ID carries:
        // it is the position pulsar-rs wrote for that message.
        let batch_member_id = MessageId {
            ledger_id: 1,
            entry_id: 134,
            batch_index: 3,
            partition: -1,
            batch_size: 6,
        };

        let position = msg_id_to_position(&batch_member_id);
        assert_eq!(
            position.to_string(),
            format!("{:0>20},{:0>20},{:010},,", 1, 134, 3)
        );
        let retrieved_id = msg_id_from_position(&position)
            .expect("Successfully deserialize message ID from position.");
        assert_eq!(
            retrieved_id,
            MessageId {
                batch_size: -1,
                ..batch_member_id
            }
        );

        let partitioned_id = MessageId {
            ledger_id: 1,
            entry_id: 134,
            batch_index: 3,
            partition: 5,
            batch_size: 6,
        };

        let position = msg_id_to_position(&partitioned_id);
        assert_eq!(
            position.to_string(),
            format!("{:0>20},{:0>20},{:010},{:010},", 1, 134, 3, 5)
        );
        let retrieved_id = msg_id_from_position(&position)
            .expect("Successfully deserialize message ID from position.");
        assert_eq!(
            retrieved_id,
            MessageId {
                batch_size: -1,
                ..partitioned_id
            }
        );

        for batch_size in [-1, 0] {
            let unbatched_id = MessageId {
                ledger_id: 1,
                entry_id: 4,
                batch_index: -1,
                partition: -1,
                batch_size,
            };

            let position = msg_id_to_position(&unbatched_id);
            assert_eq!(position.to_string(), format!("{:0>20},{:0>20},,,", 1, 4));
            let retrieved_id = msg_id_from_position(&position)
                .expect("Successfully deserialize message ID from position.");
            assert_eq!(
                retrieved_id,
                MessageId {
                    batch_size: -1,
                    ..unbatched_id
                }
            );
        }

        // A position that carries a batch size is still read.
        let position_with_batch_size = Position::from(format!(
            "{:0>20},{:0>20},{:010},{:010},{:010}",
            1, 134, 3, 5, 6
        ));
        assert_eq!(
            msg_id_from_position(&position_with_batch_size),
            Some(partitioned_id)
        );
    }

    #[test]
    fn test_oauth2_key_file_from_data_url() {
        let key_file = r#"{"client_id":"id","client_secret":"secret"}"#;
        assert_eq!(
            oauth2_key_file_from_data_url(&format!("application/json,{key_file}")).unwrap(),
            key_file.as_bytes()
        );
        assert_eq!(
            oauth2_key_file_from_data_url(
                "application/json;base64,\
                 eyJjbGllbnRfaWQiOiJpZCIsImNsaWVudF9zZWNyZXQiOiJzZWNyZXQifQ=="
            )
            .unwrap(),
            key_file.as_bytes()
        );
        oauth2_key_file_from_data_url("application/json;base64").unwrap_err();
        oauth2_key_file_from_data_url("application/json;base64,not base64").unwrap_err();
    }

    #[tokio::test]
    async fn test_oauth2_credentials_rejects_other_schemes() {
        let error = oauth2_credentials("https://example.com/key.json")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unsupported"));
    }
}

#[cfg(all(test, feature = "pulsar-broker-tests"))]
mod pulsar_broker_tests {
    use std::collections::HashSet;
    use std::num::NonZeroUsize;
    use std::ops::Range;

    use magnetar::OutgoingMessage;
    use quickwit_actors::{ActorHandle, HEARTBEAT, Inbox, Universe};
    use quickwit_common::rand::append_random_suffix;
    use quickwit_config::{SourceConfig, SourceInputFormat, SourceParams};
    use quickwit_metastore::checkpoint::{PartitionId, SourceCheckpointDelta};
    use quickwit_metastore::metastore_for_test;
    use quickwit_proto::metastore::MetastoreServiceClient;
    use reqwest::StatusCode;

    use super::*;
    use crate::actors::DocProcessor;
    use crate::source::pulsar_source::msg_id_to_position;
    use crate::source::test_setup_helper::setup_index;
    use crate::source::tests::SourceRuntimeBuilder;
    use crate::source::{RawDocBatch, SourceActor, SuggestTruncate, quickwit_supported_sources};

    static PULSAR_URI: &str = "pulsar://localhost:6650";
    static PULSAR_ADMIN_URI: &str = "http://localhost:8081";
    static CLIENT_NAME: &str = "quickwit-tester";

    macro_rules! positions {
        ($($partition:expr => $position:expr $(,)?)*) => {{
            let mut positions = BTreeMap::new();
            $(
                positions.insert(PartitionId::from($partition), Position::offset($position));
            )*
            positions
        }};
    }

    macro_rules! checkpoints {
        ($($partition:expr => $position:expr $(,)?)*) => {{
            let mut checkpoint = SourceCheckpointDelta::default();
            $(
                checkpoint.record_partition_delta(
                    PartitionId::from($partition),
                    Position::Beginning,
                    $position,
                ).unwrap();
            )*
            checkpoint
        }};
    }

    fn get_source_config<S: AsRef<str>>(
        topics: impl IntoIterator<Item = S>,
    ) -> (String, SourceConfig) {
        let source_id = append_random_suffix("test-pulsar-source--source");
        let source_config = SourceConfig {
            source_id: source_id.clone(),
            num_pipelines: NonZeroUsize::MIN,
            enabled: true,
            source_params: SourceParams::Pulsar(PulsarSourceParams {
                topics: topics.into_iter().map(|v| v.as_ref().to_string()).collect(),
                address: PULSAR_URI.to_string(),
                consumer_name: CLIENT_NAME.to_string(),
                authentication: None,
            }),
            transform_config: None,
            input_format: SourceInputFormat::Json,
        };
        (source_id, source_config)
    }

    fn merge_doc_batches(batches: Vec<RawDocBatch>) -> RawDocBatch {
        let mut merged_batch = RawDocBatch::default();
        for batch in batches {
            merged_batch.docs.extend(batch.docs);
            merged_batch
                .checkpoint_delta
                .extend(batch.checkpoint_delta)
                .unwrap();
        }
        merged_batch
            .docs
            .sort_by(|left, right| left.doc.cmp(&right.doc));
        merged_batch
    }

    struct TopicData {
        messages: Vec<String>,
        expected_position: Position,
    }

    impl TopicData {
        fn num_bytes(&self) -> usize {
            self.messages.iter().map(|v| v.len()).sum::<usize>()
        }

        fn len(&self) -> usize {
            self.messages.len()
        }
    }

    /// Populates a given set of topics with messages produced by closure `M`
    ///
    /// A set of messages and it's expected last checkpoint position is returned
    /// for each topic provided.
    async fn populate_topic<'a, S: AsRef<str> + 'a, M>(
        topics: impl IntoIterator<Item = S>,
        range_message_ids: Range<usize>,
        message_fn: M,
    ) -> anyhow::Result<Vec<TopicData>>
    where
        M: Fn(&str, usize) -> JsonValue,
    {
        let client = PulsarClient::builder()
            .service_url(PULSAR_URI)
            .build()
            .await?;

        let mut pending_messages = Vec::new();
        for topic in topics {
            let mut topic_messages = Vec::with_capacity(range_message_ids.len());
            for id in range_message_ids.clone() {
                let msg = (message_fn)(topic.as_ref(), id).to_string();
                topic_messages.push(msg);
            }

            let num_partitions = client.partitions_for_topic(topic.as_ref()).await?;
            let mut message_ids: Vec<MessageId> = Vec::with_capacity(topic_messages.len());
            if num_partitions == 0 {
                let producer = client
                    .producer(topic.as_ref())
                    .name(append_random_suffix(CLIENT_NAME))
                    .create()
                    .await?;
                let sends = topic_messages
                    .iter()
                    .map(|msg| producer.send(OutgoingMessage::with_payload(msg.clone()).into()));
                for result in join_all(sends).await {
                    message_ids.push(result?);
                }
                producer.close().await.expect("Close connection.");
            } else {
                let producer = client
                    .partitioned_producer(topic.as_ref())
                    .name(append_random_suffix(CLIENT_NAME))
                    .create()
                    .await?;
                for msg in &topic_messages {
                    let message = OutgoingMessage::with_payload(msg.clone());
                    message_ids.push(producer.send(message).await?);
                }
                producer.close().await.expect("Close connection.");
            }

            let mut last_expected_position = Position::Beginning;
            for msg_id in &message_ids {
                last_expected_position = msg_id_to_position(msg_id);
            }

            topic_messages.sort();
            pending_messages.push(TopicData {
                messages: topic_messages,
                expected_position: last_expected_position,
            });
        }
        client.close().await;

        Ok(pending_messages)
    }

    async fn wait_for_completion(
        source_handle: ActorHandle<SourceActor>,
        num_expected: usize,
        partition: PartitionId,
        truncate_to: Position,
    ) -> JsonValue {
        loop {
            let observation = source_handle.observe().await;
            let value = observation.state;
            let num_messages_processed = value
                .get("num_messages_processed")
                .unwrap()
                .as_u64()
                .unwrap();
            if num_messages_processed >= num_expected as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        let mut checkpoint = SourceCheckpoint::default();
        checkpoint
            .try_apply_delta(checkpoints!(partition => truncate_to))
            .expect("Create checkpoint");
        let truncate = SuggestTruncate::new(checkpoint);
        source_handle
            .mailbox()
            .send_message(truncate)
            .await
            .expect("Truncate");

        let (_exit_status, exit_state) = source_handle.quit().await;
        exit_state
    }

    /// Waits until the source has processed `num_expected` messages.
    async fn wait_for_messages(source_handle: &ActorHandle<SourceActor>, num_expected: usize) {
        loop {
            let observation = source_handle.observe().await;
            let num_messages_processed = observation
                .state
                .get("num_messages_processed")
                .unwrap()
                .as_u64()
                .unwrap();
            if num_messages_processed >= num_expected as u64 {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Unloads a topic from its broker. The broker detaches every consumer and
    /// producer of the topic, as it does when it restarts or hands the topic
    /// over to another broker.
    async fn unload_topic(topic: &str) {
        let client = reqwest::Client::new();
        let res = client
            .put(format!(
                "{PULSAR_ADMIN_URI}/admin/v2/persistent/public/default/{topic}/unload"
            ))
            .send()
            .await
            .expect("Send admin request");

        assert_eq!(
            res.status(),
            StatusCode::NO_CONTENT,
            "Expect 204 status code."
        );
    }

    async fn create_partitioned_topic(topic: &str, num_partitions: usize) {
        let client = reqwest::Client::new();
        let res = client
            .put(format!(
                "{PULSAR_ADMIN_URI}/admin/v2/persistent/public/default/{topic}/partitions"
            ))
            .body(num_partitions.to_string())
            .header("content-type", b"application/json".as_ref())
            .send()
            .await
            .expect("Send admin request");

        assert_eq!(
            res.status(),
            StatusCode::NO_CONTENT,
            "Expect 204 status code."
        );
    }

    async fn create_source(
        universe: &Universe,
        _metastore: MetastoreServiceClient,
        index_uid: IndexUid,
        source_config: SourceConfig,
        _start_checkpoint: SourceCheckpoint,
    ) -> anyhow::Result<(ActorHandle<SourceActor>, Inbox<DocProcessor>)> {
        let source_loader = quickwit_supported_sources();
        let source_runtime = SourceRuntimeBuilder::new(index_uid, source_config).build();
        let source = source_loader.load_source(source_runtime).await?;
        let (doc_processor_mailbox, doc_processor_inbox) = universe.create_test_mailbox();
        let source_actor = SourceActor::new(source, doc_processor_mailbox);
        let (_source_mailbox, source_handle) = universe.spawn_builder().spawn(source_actor);

        Ok((source_handle, doc_processor_inbox))
    }

    fn message_generator(topic: &str, id: usize) -> JsonValue {
        json!({
            "id": id.to_string(),
            "topic": topic,
            "timestamp": 1674515715,
            "body": "Hello, world! This is some test data.",
        })
    }

    fn count_unique_messages_in_batches(batches: &[RawDocBatch]) -> usize {
        let message_ids_topic: HashSet<String> = batches
            .iter()
            .flat_map(|batch| &batch.docs)
            .map(|raw_doc| {
                let json_doc = serde_json::from_slice::<serde_json::Value>(&raw_doc.doc).unwrap();
                let id: &str = json_doc.get("id").unwrap().as_str().unwrap();
                let topic: &str = json_doc.get("topic").unwrap().as_str().unwrap();
                format!("{id}-{topic}")
            })
            .collect();
        message_ids_topic.len()
    }

    #[tokio::test]
    async fn test_doc_batching_logic() {
        let topic = append_random_suffix("test-pulsar-source-topic");

        let index_id = append_random_suffix("test-pulsar-source-index");
        let index_uid = IndexUid::new_with_random_ulid(&index_id);
        let (_source_id, source_config) = get_source_config([&topic]);
        let params = if let SourceParams::Pulsar(params) = source_config.clone().source_params {
            params
        } else {
            unreachable!()
        };

        let source_runtime = SourceRuntimeBuilder::new(index_uid, source_config).build();
        let mut pulsar_source = PulsarSource::try_new(source_runtime, params)
            .await
            .expect("Setup pulsar source");

        let position = Position::Beginning;
        let mut batch = BatchBuilder::new(SourceType::Pulsar);
        pulsar_source
            .add_doc_to_batch(&topic, position, Bytes::from_static(b""), &mut batch)
            .expect("Add batch should not error on empty doc.");
        assert_eq!(pulsar_source.state.num_invalid_messages, 1);
        assert_eq!(pulsar_source.state.num_messages_processed, 0);
        assert_eq!(pulsar_source.state.num_bytes_processed, 0);
        assert!(pulsar_source.current_positions.is_empty());
        assert_eq!(batch.num_bytes, 0);
        assert!(batch.docs.is_empty());

        let position = Position::offset(1u64); // Used for testing simplicity.
        let mut batch = BatchBuilder::new(SourceType::Pulsar);
        let doc = Bytes::from_static(b"some-demo-data");
        pulsar_source
            .add_doc_to_batch(&topic, position, doc, &mut batch)
            .expect("Add batch should not error on empty doc.");

        assert_eq!(pulsar_source.state.num_invalid_messages, 1);
        assert_eq!(pulsar_source.state.num_messages_processed, 1);
        assert_eq!(pulsar_source.state.num_bytes_processed, 14);
        assert_eq!(
            pulsar_source.current_positions,
            positions!(topic.as_str() => 1u64)
        );
        assert_eq!(batch.num_bytes, 14);
        assert_eq!(batch.docs.len(), 1);

        let position = Position::offset(4u64); // Used for testing simplicity.
        let mut batch = BatchBuilder::new(SourceType::Pulsar);
        let doc = Bytes::from_static(b"some-demo-data-2");
        pulsar_source
            .add_doc_to_batch(&topic, position, doc, &mut batch)
            .expect("Add batch should not error on empty doc.");
        assert_eq!(pulsar_source.state.num_invalid_messages, 1);
        assert_eq!(pulsar_source.state.num_messages_processed, 2);
        assert_eq!(pulsar_source.state.num_bytes_processed, 30);
        assert_eq!(
            pulsar_source.current_positions,
            positions!(topic.as_str() => 4u64)
        );
        assert_eq!(batch.num_bytes, 16);
        assert_eq!(batch.docs.len(), 1);

        let mut expected_checkpoint_delta = SourceCheckpointDelta::default();
        expected_checkpoint_delta
            .record_partition_delta(
                PartitionId::from(topic.as_str()),
                Position::offset(1u64),
                Position::offset(4u64),
            )
            .unwrap();
        assert_eq!(batch.checkpoint_delta, expected_checkpoint_delta);
    }

    #[tokio::test]
    async fn test_topic_ingestion() {
        let universe = Universe::with_accelerated_time();
        let metastore = metastore_for_test();
        let topic = append_random_suffix("test-pulsar-source--topic-ingestion--topic");

        let index_id = append_random_suffix("test-pulsar-source--topic-ingestion--index");
        let (source_id, source_config) = get_source_config([&topic]);

        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let (source_handle, doc_processor_inbox) = create_source(
            &universe,
            metastore,
            index_uid.clone(),
            source_config,
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let expected_docs = populate_topic([&topic], 0..10, message_generator)
            .await
            .unwrap();

        let exit_state = wait_for_completion(
            source_handle,
            expected_docs[0].len(),
            PartitionId::from(topic.clone()),
            expected_docs[0].expected_position.clone(),
        )
        .await;
        let messages: Vec<RawDocBatch> = doc_processor_inbox.drain_for_test_typed();
        assert!(!messages.is_empty());

        let batch = merge_doc_batches(messages);
        assert_eq!(batch.docs_for_test(), expected_docs[0].messages);
        assert_eq!(
            batch.checkpoint_delta,
            checkpoints!(topic.as_str() => expected_docs[0].expected_position.clone())
        );

        let num_bytes = expected_docs[0].num_bytes();
        let expected_state = json!({
            "index_id": index_id,
            "source_id": source_id,
            "topics": vec![topic],
            "subscription_name": subscription_name(&index_uid, &source_id),
            "consumer_name": CLIENT_NAME,
            // Read once the source is closed: it holds no consumer any more.
            "partitions": {},
            "num_bytes_processed": num_bytes,
            "num_messages_processed": 10,
            "num_invalid_messages": 0,
        });
        assert_eq!(exit_state, expected_state);
    }

    #[tokio::test]
    async fn test_multi_topic_ingestion() {
        let universe = Universe::with_accelerated_time();
        let metastore = metastore_for_test();
        let topic1 = append_random_suffix("test-pulsar-source--topic-ingestion--topic");
        let topic2 = append_random_suffix("test-pulsar-source--topic-ingestion--topic");

        let index_id = append_random_suffix("test-pulsar-source--topic-ingestion--index");
        let (source_id, source_config) = get_source_config([&topic1, &topic2]);

        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let (source_handle, doc_processor_inbox) = create_source(
            &universe,
            metastore,
            index_uid.clone(),
            source_config,
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let expected_docs = populate_topic([&topic1, &topic2], 0..10, message_generator)
            .await
            .unwrap();

        let mut combined_messages = expected_docs
            .iter()
            .flat_map(|v| &v.messages)
            .cloned()
            .collect::<Vec<_>>();
        combined_messages.sort();

        let exit_state = wait_for_completion(
            source_handle,
            combined_messages.len(),
            PartitionId::from(topic1.clone()),
            expected_docs[0].expected_position.clone(),
        )
        .await;
        let messages: Vec<RawDocBatch> = doc_processor_inbox.drain_for_test_typed();
        assert!(!messages.is_empty());

        let batch = merge_doc_batches(messages);
        assert_eq!(batch.docs_for_test(), combined_messages);
        assert_eq!(
            batch.checkpoint_delta,
            checkpoints! {
                topic1.as_str() => expected_docs[0].expected_position.clone(),
                topic2.as_str() => expected_docs[1].expected_position.clone(),
            }
        );

        let num_bytes = expected_docs[0].num_bytes() + expected_docs[1].num_bytes();
        let expected_state = json!({
            "index_id": index_id,
            "source_id": source_id,
            "topics": vec![topic1, topic2],
            "subscription_name": subscription_name(&index_uid, &source_id),
            "consumer_name": CLIENT_NAME,
            // Read once the source is closed: it holds no consumer any more.
            "partitions": {},
            "num_bytes_processed": num_bytes,
            "num_messages_processed": 20,
            "num_invalid_messages": 0,
        });
        assert_eq!(exit_state, expected_state);
    }

    #[tokio::test]
    async fn test_partitioned_topic_single_consumer_ingestion() {
        let universe = Universe::with_accelerated_time();
        let metastore = metastore_for_test();
        let topic = append_random_suffix("test-pulsar-source--partitioned-single-consumer--topic");

        let index_id =
            append_random_suffix("test-pulsar-source--partitioned-single-consumer--index");
        let (source_id, source_config) = get_source_config([&topic]);

        create_partitioned_topic(&topic, 2).await;
        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let (source_handle, doc_processor_inbox) = create_source(
            &universe,
            metastore,
            index_uid.clone(),
            source_config,
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let expected_docs = populate_topic([&topic], 0..10, message_generator)
            .await
            .unwrap();

        let exit_state = wait_for_completion(
            source_handle,
            expected_docs.len(),
            PartitionId::from(topic.clone()),
            expected_docs[0].expected_position.clone(),
        )
        .await;
        let messages: Vec<RawDocBatch> = doc_processor_inbox.drain_for_test_typed();
        assert!(!messages.is_empty());

        let batch = merge_doc_batches(messages);
        assert_eq!(batch.docs_for_test(), expected_docs[0].messages);

        let num_bytes = expected_docs[0].num_bytes();
        let expected_state = json!({
            "index_id": index_id,
            "source_id": source_id,
            "topics": vec![topic],
            "subscription_name": subscription_name(&index_uid, &source_id),
            "consumer_name": CLIENT_NAME,
            // Read once the source is closed: it holds no consumer any more.
            "partitions": {},
            "num_bytes_processed": num_bytes,
            "num_messages_processed": 10,
            "num_invalid_messages": 0,
        });
        assert_eq!(exit_state, expected_state);
    }

    #[tokio::test]
    async fn test_partitioned_topic_ingestion_resumes_after_unload() {
        let universe = Universe::with_accelerated_time();
        let metastore = metastore_for_test();
        let topic = append_random_suffix("test-pulsar-source--partitioned-unload--topic");

        let index_id = append_random_suffix("test-pulsar-source--partitioned-unload--index");
        let (_source_id, source_config) = get_source_config([&topic]);

        create_partitioned_topic(&topic, 2).await;
        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let (source_handle, doc_processor_inbox) = create_source(
            &universe,
            metastore,
            index_uid.clone(),
            source_config,
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let docs_before_unload = populate_topic([&topic], 0..10, message_generator)
            .await
            .unwrap();
        wait_for_messages(&source_handle, 10).await;

        // Both partitions lose their consumer. Nothing tells the source: it has
        // to read them again by itself.
        for partition in 0..2 {
            unload_topic(&format!("{topic}-partition-{partition}")).await;
        }

        let docs_after_unload = populate_topic([&topic], 10..20, message_generator)
            .await
            .unwrap();

        let exit_state = wait_for_completion(
            source_handle,
            20,
            PartitionId::from(topic.clone()),
            docs_after_unload[0].expected_position.clone(),
        )
        .await;
        let messages: Vec<RawDocBatch> = doc_processor_inbox.drain_for_test_typed();
        let batch = merge_doc_batches(messages);

        let mut expected_messages = docs_before_unload[0].messages.clone();
        expected_messages.extend(docs_after_unload[0].messages.iter().cloned());
        expected_messages.sort();
        // Each message once: what the broker delivers again after the unload is
        // behind the positions of the source.
        assert_eq!(batch.docs_for_test(), expected_messages);
        assert_eq!(
            exit_state.get("num_messages_processed").unwrap().as_u64(),
            Some(20)
        );
    }

    #[tokio::test]
    async fn test_partitioned_topic_multi_consumer_ingestion() {
        let universe = Universe::with_accelerated_time();
        let metastore = metastore_for_test();
        let topic = append_random_suffix("test-pulsar-source--partitioned-multi-consumer--topic");

        let index_id =
            append_random_suffix("test-pulsar-source--partitioned-multi-consumer--index");
        let (source_id, source_config) = get_source_config([&topic]);

        create_partitioned_topic(&topic, 2).await;
        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let topic_partition_1 = format!("{topic}-partition-0");
        let topic_partition_2 = format!("{topic}-partition-1");

        let (source_handle1, doc_processor_inbox1) = create_source(
            &universe,
            metastore.clone(),
            index_uid.clone(),
            source_config.clone(),
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let (source_handle2, doc_processor_inbox2) = create_source(
            &universe,
            metastore,
            index_uid.clone(),
            source_config,
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        let expected_docs = populate_topic(
            [&topic_partition_1, &topic_partition_2],
            0..10,
            message_generator,
        )
        .await
        .unwrap();

        let exit_state1 = wait_for_completion(
            source_handle1,
            10,
            PartitionId::from(topic_partition_1.clone()),
            expected_docs[0].expected_position.clone(),
        )
        .await;
        let exit_state2 = wait_for_completion(
            source_handle2,
            10,
            PartitionId::from(topic_partition_2.clone()),
            expected_docs[1].expected_position.clone(),
        )
        .await;
        let messages1: Vec<RawDocBatch> = doc_processor_inbox1.drain_for_test_typed();
        assert!(!messages1.is_empty());
        let messages2: Vec<RawDocBatch> = doc_processor_inbox2.drain_for_test_typed();
        assert!(!messages2.is_empty());

        let batch1 = merge_doc_batches(messages1);
        assert_eq!(batch1.docs_for_test(), expected_docs[0].messages);

        let batch2 = merge_doc_batches(messages2);
        assert_eq!(batch2.docs_for_test(), expected_docs[1].messages);

        let num_bytes = expected_docs[1].num_bytes();
        let expected_state = json!({
            "index_id": index_id,
            "source_id": source_id,
            "topics": vec![topic],
            "subscription_name": subscription_name(&index_uid, &source_id),
            "consumer_name": CLIENT_NAME,
            // Read once the source is closed: it holds no consumer any more.
            "partitions": {},
            "num_bytes_processed": num_bytes,
            "num_messages_processed": 10,
            "num_invalid_messages": 0,
        });
        assert_eq!(exit_state1, expected_state);
        assert_eq!(exit_state2, expected_state);
    }

    #[tokio::test]
    async fn test_partitioned_topic_multi_consumer_ingestion_with_failover() {
        // We test successive failures of one source and observe pulsar failover mechanism.
        quickwit_common::setup_logging_for_test();
        let universe = Universe::new();
        let metastore = metastore_for_test();
        let topic =
            append_random_suffix("test-pulsar-source--partitioned-multi-consumer-failure--topic");

        let index_id =
            append_random_suffix("test-pulsar-source--partitioned-multi-consumer-failure--index");
        let (_, source_config) = get_source_config([&topic]);

        create_partitioned_topic(&topic, 2).await;
        let index_uid = setup_index(metastore.clone(), &index_id, &source_config, &[]).await;

        let topic_partition_1 = format!("{topic}-partition-0");
        let topic_partition_2 = format!("{topic}-partition-1");

        let (_source_handle1, doc_processor_inbox1) = create_source(
            &universe,
            metastore.clone(),
            index_uid.clone(),
            source_config.clone(),
            SourceCheckpoint::default(),
        )
        .await
        .expect("Create source");

        // Send 10 messages on each topic and kill the source 5 times.
        for idx in 0..5 {
            let (source_handle2, _) = create_source(
                &universe,
                metastore.clone(),
                index_uid.clone(),
                source_config.clone(),
                SourceCheckpoint::default(),
            )
            .await
            .expect("Create source");
            populate_topic(
                [&topic_partition_1, &topic_partition_2],
                idx * 10..(idx + 1) * 10,
                message_generator,
            )
            .await
            .unwrap();
            tokio::time::sleep(*HEARTBEAT * 5).await;
            source_handle2.kill().await;
        }

        let messages1: Vec<RawDocBatch> = doc_processor_inbox1.drain_for_test_typed();
        assert!(!messages1.is_empty());
        let num_docs_sent_to_doc_processor: usize =
            messages1.iter().map(|batch| batch.docs.len()).sum();
        assert_eq!(100, num_docs_sent_to_doc_processor);
        // Check that we have received all the messages without duplicates.
        assert_eq!(100, count_unique_messages_in_batches(&messages1));
        universe.assert_quit().await;
    }
}
