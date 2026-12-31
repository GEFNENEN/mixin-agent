//! Client connection to the daemon supervisor socket.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::{Duration, Instant};

use pa_types::daemon::{
    DaemonCommand, DaemonCommandFrameType, DaemonProtocolInfo, DaemonResponse,
    DAEMON_PROTOCOL_NAME, DAEMON_PROTOCOL_VERSION,
};
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch, Mutex};

/// Response timeout for session-scoped commands.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The default window a reconnecting link keeps retrying a dead daemon
/// connection before declaring it unrecoverable (the TUI's daemon-restart
/// reconnect window, spec §10.2).
pub(crate) const RECONNECT_WINDOW: Duration = Duration::from_mins(10);
/// The first reconnect retry delay; doubles per failed attempt up to the cap.
const RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(2);

/// One frame the link's reader classified, in wire order.
enum ReadFrame {
    Response(DaemonResponse),
    Frame(LinkFrame),
}

/// A frame for the link's consumer (responses go to their waiters).
pub(crate) enum LinkFrame {
    Event(Value),
    /// The daemon-global heartbeat-catalog broadcast the supervisor
    /// re-broadcasts to every client (`heartbeats_changed`).
    HeartbeatsChanged,
    /// A worker re-host moved an attached session to a new active id
    /// (`session_binding`).
    SessionBinding(Value),
    /// A reconnecting link opened a fresh daemon connection after its
    /// previous one closed. The owner restores its attached session state
    /// and calls `open_session_gate` before session-scoped requests are
    /// dispatched again.
    Reconnected,
}

/// The transport state of a reconnecting link, read by readiness waits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LinkTransportState {
    Connected,
    Reconnecting,
    Failed(String),
}

/// Which readiness gate one exchange waits for before dispatching.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadyGate {
    /// The live transport plus the owner's post-reconnect session restore.
    Session,
    /// The live transport alone (the owner's own re-attach exchange).
    Transport,
}

/// One live socket connection: the writer queue plus the negotiated
/// protocol metadata. Swapped on every reconnect.
struct LinkConnection {
    writer: mpsc::UnboundedSender<String>,
    protocol_version: u64,
    server_capabilities: Vec<String>,
}

/// How a link recovers from a closed daemon connection. `None` keeps the
/// one-shot link whose `next_frame` returns `None` when the socket closes
/// (A2A mode).
struct ReconnectPolicy {
    socket_path: PathBuf,
    window: Duration,
}

/// The established socket halves of one connection attempt.
struct Established {
    writer: mpsc::UnboundedSender<String>,
    frames: mpsc::UnboundedReceiver<ReadFrame>,
    protocol_version: u64,
    server_capabilities: Vec<String>,
}

/// A command execution failure: a close that beat the dispatch never sent
/// the command (safe to dispatch once on the next live connection), every
/// other failure is final for the exchange.
#[derive(Debug)]
pub(crate) enum DispatchError {
    ClosedBeforeSend(anyhow::Error),
    Failed(anyhow::Error),
}

impl std::fmt::Display for DispatchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DispatchError::ClosedBeforeSend(error) | DispatchError::Failed(error) => {
                std::fmt::Display::fmt(error, formatter)
            }
        }
    }
}

/// A client connection to the supervisor socket: JSONL command envelopes
/// out, responses matched by id, session events forwarded raw.
pub(crate) struct DaemonLink {
    /// The live connection; `None` while the link is closed or
    /// reconnecting. The pending map is cleared under this lock so a
    /// request racing the close can never park unnoticed.
    connection: StdMutex<Option<LinkConnection>>,
    pending: Arc<StdMutex<HashMap<String, oneshot::Sender<DaemonResponse>>>>,
    /// The current connection's frame receiver; replaced on reconnect.
    frames: Mutex<Option<mpsc::UnboundedReceiver<ReadFrame>>>,
    next_request_id: AtomicU64,
    /// The mode name that prefixes request and client ids (`acp`, `a2a`).
    label: &'static str,
    reconnect: Option<ReconnectPolicy>,
    transport: watch::Sender<LinkTransportState>,
    /// The owner's post-reconnect session restore gate: closed when the
    /// connection dies, opened by `open_session_gate` after its re-attach.
    session_ready: watch::Sender<bool>,
    generation: AtomicU64,
    /// The monotonic deadline of the reconnect window currently in flight.
    reconnect_deadline: StdMutex<Option<Instant>>,
    /// Connect attempts since the last successful session restore: a daemon
    /// that accepts and immediately closes still backs off instead of
    /// spinning.
    reconnect_attempts: AtomicU32,
}

fn lock<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl DaemonLink {
    pub(crate) async fn connect(socket_path: &Path, label: &'static str) -> anyhow::Result<Self> {
        let established = establish(socket_path).await?;
        Ok(Self::from_established(established, label, None))
    }

    /// A link that reconnects after its daemon connection closes (ACP
    /// mode): `next_frame` retries the socket with backoff for `window`
    /// and yields `LinkFrame::Reconnected` on success, or `None` once the
    /// window expires.
    pub(crate) async fn connect_reconnecting(
        socket_path: &Path,
        label: &'static str,
        window: Duration,
    ) -> anyhow::Result<Self> {
        let established = establish(socket_path).await?;
        Ok(Self::from_established(
            established,
            label,
            Some(ReconnectPolicy {
                socket_path: socket_path.to_path_buf(),
                window,
            }),
        ))
    }

    fn from_established(
        established: Established,
        label: &'static str,
        reconnect: Option<ReconnectPolicy>,
    ) -> Self {
        DaemonLink {
            connection: StdMutex::new(Some(LinkConnection {
                writer: established.writer,
                protocol_version: established.protocol_version,
                server_capabilities: established.server_capabilities,
            })),
            pending: Arc::new(StdMutex::new(HashMap::new())),
            frames: Mutex::new(Some(established.frames)),
            next_request_id: AtomicU64::new(0),
            label,
            reconnect,
            transport: watch::channel(LinkTransportState::Connected).0,
            session_ready: watch::channel(true).0,
            generation: AtomicU64::new(1),
            reconnect_deadline: StdMutex::new(None),
            reconnect_attempts: AtomicU32::new(0),
        }
    }

    /// The next event or broadcast frame, in wire order. Responses are
    /// handed to their waiters on the way, so every event the daemon sent
    /// before a response is returned before that response resolves. `None`
    /// once the socket closed: the pending requests fail, and a
    /// reconnecting link retries inside the reconnect window, returning
    /// `LinkFrame::Reconnected` once a fresh connection is up. One consumer
    /// task calls this.
    pub(crate) async fn next_frame(&self) -> Option<LinkFrame> {
        loop {
            let received = {
                let mut frames = self.frames.lock().await;
                let receiver = frames.as_mut()?;
                receiver.recv().await
            };
            match received {
                Some(ReadFrame::Response(response)) => {
                    let id = response.id.clone().unwrap_or_default();
                    if let Some(tx) = lock(&self.pending).remove(&id) {
                        let _ = tx.send(response);
                    }
                }
                Some(ReadFrame::Frame(frame)) => return Some(frame),
                None => {
                    self.connection_died();
                    self.reconnect.as_ref()?;
                    if matches!(*self.transport.borrow(), LinkTransportState::Failed(_)) {
                        return None;
                    }
                    if self.reconnect_now().await {
                        return Some(LinkFrame::Reconnected);
                    }
                    return None;
                }
            }
        }
    }

    /// Send one command envelope and wait for the matching response
    /// under the session-scoped response timeout.
    pub(crate) async fn request(&self, command: DaemonCommand) -> anyhow::Result<DaemonResponse> {
        self.exchange(command, Some(REQUEST_TIMEOUT), ReadyGate::Session)
            .await
    }

    /// The owner's post-reconnect session restore exchange: waits only for
    /// the live transport, not for the session gate it is about to open.
    pub(crate) async fn request_reattach(
        &self,
        command: DaemonCommand,
    ) -> anyhow::Result<DaemonResponse> {
        self.exchange(command, Some(REQUEST_TIMEOUT), ReadyGate::Transport)
            .await
    }

    /// Whether the linked daemon advertised `capability` in its hello: the
    /// gate for capability-scoped worker commands.
    pub(crate) fn supports_server_capability(&self, capability: &str) -> bool {
        lock(&self.connection).as_ref().is_some_and(|connection| {
            connection
                .server_capabilities
                .iter()
                .any(|entry| entry == capability)
        })
    }

    pub(crate) async fn request_ok(&self, command: DaemonCommand) -> anyhow::Result<()> {
        let response = self.request(command).await?;
        if !response.success {
            anyhow::bail!(response
                .error
                .unwrap_or_else(|| "unknown error".to_string()));
        }
        Ok(())
    }

    /// Send one command envelope with no fixed cap: the response or the
    /// link close ends the wait (turn-long commands — declared
    /// divergence, TS caps them at 24 h; the link-close signal is the
    /// liveness bound here, not a timer).
    pub(crate) async fn request_until_close(
        &self,
        command: DaemonCommand,
    ) -> anyhow::Result<DaemonResponse> {
        self.exchange(command, None, ReadyGate::Session).await
    }

    /// Wait until a reconnecting link is live and its owner restored the
    /// attached session (no-op for a one-shot link). Errors once the link
    /// gave up reconnecting.
    pub(crate) async fn wait_session_ready(&self) -> anyhow::Result<()> {
        self.wait_ready(ReadyGate::Session).await
    }

    /// The reconnect generation of the live connection: a fresh value on
    /// every successful re-establish, so a stale re-attach cannot reopen
    /// the gate over a newer connection.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Whether the transport currently holds a live connection.
    pub(crate) fn transport_connected(&self) -> bool {
        matches!(*self.transport.borrow(), LinkTransportState::Connected)
    }

    /// The deadline of the reconnect window in flight, if a reconnect is
    /// recovering from a closed connection.
    pub(crate) fn reconnect_deadline(&self) -> Option<Instant> {
        *lock(&self.reconnect_deadline)
    }

    /// Why the link stopped serving: the `Failed` reason once a one-shot
    /// link closed or a reconnecting link exhausted its window.
    pub(crate) fn failure_reason(&self) -> Option<String> {
        match &*self.transport.borrow() {
            LinkTransportState::Failed(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    /// Open the session gate after the owner restored its session on
    /// `generation`; a stale generation cannot reopen it. A successful
    /// restore also starts the next reconnect window fresh.
    pub(crate) fn open_session_gate(&self, generation: u64) {
        // The check and the gate open hold the connection lock so a close
        // racing this restore cannot leave the gate open over a dead or
        // newer connection.
        let connection = lock(&self.connection);
        if self.generation.load(Ordering::SeqCst) != generation || connection.is_none() {
            return;
        }
        *lock(&self.reconnect_deadline) = None;
        self.reconnect_attempts.store(0, Ordering::SeqCst);
        self.session_ready.send_replace(true);
    }

    /// Give up on a live connection whose session restore cannot succeed
    /// (or whose reconnect window expired): every waiting request fails
    /// with `reason` and the next `next_frame` poll ends.
    pub(crate) fn fail_reconnect(&self, reason: &str) {
        {
            let mut connection = lock(&self.connection);
            *connection = None;
            lock(&self.pending).clear();
        }
        self.transport
            .send_replace(LinkTransportState::Failed(reason.to_string()));
    }

    /// One exchange: wait for readiness, send the envelope, then wait for
    /// the answer. A close racing the send never received the command and
    /// is retried once the link is live again; a request that was sent and
    /// then lost fails (its outcome is unknown — never replay it).
    async fn exchange(
        &self,
        command: DaemonCommand,
        timeout: Option<std::time::Duration>,
        gate: ReadyGate,
    ) -> anyhow::Result<DaemonResponse> {
        let (id, rx) = loop {
            self.wait_ready(gate).await?;
            match self.dispatch(&command) {
                Ok(dispatched) => break dispatched,
                Err(DispatchError::ClosedBeforeSend(_)) if self.reconnect.is_some() => {}
                Err(DispatchError::ClosedBeforeSend(error) | DispatchError::Failed(error)) => {
                    return Err(error);
                }
            }
        };
        match timeout {
            Some(timeout) => tokio::time::timeout(timeout, rx).await.map_err(|_| {
                lock(&self.pending).remove(&id);
                anyhow::anyhow!("timed out waiting for the daemon response")
            })?,
            None => rx.await,
        }
        .map_err(|_| anyhow::anyhow!("the daemon connection closed mid-request"))
    }

    /// Wait until the link is ready for the chosen gate: a one-shot link
    /// dispatches immediately (its `dispatch` reports a closed socket).
    async fn wait_ready(&self, gate: ReadyGate) -> anyhow::Result<()> {
        if self.reconnect.is_none() {
            return Ok(());
        }
        let mut transport = self.transport.subscribe();
        let mut session_ready = self.session_ready.subscribe();
        loop {
            match transport.borrow().clone() {
                LinkTransportState::Failed(reason) => anyhow::bail!("{reason}"),
                LinkTransportState::Connected => {
                    if gate == ReadyGate::Transport || *session_ready.borrow() {
                        return Ok(());
                    }
                }
                LinkTransportState::Reconnecting => {}
            }
            if gate == ReadyGate::Session {
                tokio::select! {
                    changed = transport.changed() => {
                        if changed.is_err() {
                            anyhow::bail!("the daemon connection is closed");
                        }
                    }
                    changed = session_ready.changed() => {
                        if changed.is_err() {
                            anyhow::bail!("the daemon connection is closed");
                        }
                    }
                }
            } else if transport.changed().await.is_err() {
                anyhow::bail!("the daemon connection is closed");
            }
        }
    }

    /// Mark the live connection dead: fail in-flight requests, close the
    /// session gate, and move a reconnecting link to `Reconnecting`.
    fn connection_died(&self) {
        let mut connection = lock(&self.connection);
        if connection.take().is_none() {
            return;
        }
        lock(&self.pending).clear();
        if self.reconnect.is_some() {
            self.begin_reconnect_window();
        } else {
            self.transport.send_replace(LinkTransportState::Failed(
                "the daemon connection is closed".to_string(),
            ));
        }
    }

    /// Close the session gate and arm the (single) reconnect deadline.
    fn begin_reconnect_window(&self) {
        let window = self
            .reconnect
            .as_ref()
            .map_or(RECONNECT_WINDOW, |policy| policy.window);
        let mut deadline = lock(&self.reconnect_deadline);
        if deadline.is_none() {
            *deadline = Some(Instant::now() + window);
        }
        drop(deadline);
        self.session_ready.send_replace(false);
        self.transport
            .send_replace(LinkTransportState::Reconnecting);
    }

    /// Retry the socket with backoff until a fresh connection is up or
    /// the reconnect window expires.
    async fn reconnect_now(&self) -> bool {
        let Some(policy) = &self.reconnect else {
            return false;
        };
        loop {
            let deadline =
                lock(&self.reconnect_deadline).unwrap_or_else(|| Instant::now() + policy.window);
            let attempt = self.reconnect_attempts.fetch_add(1, Ordering::SeqCst);
            if attempt > 0 {
                if Instant::now() >= deadline {
                    self.fail_reconnect(
                        "the daemon connection could not be re-established before the reconnect window expired",
                    );
                    return false;
                }
                let delay =
                    backoff_for(attempt).min(deadline.saturating_duration_since(Instant::now()));
                tokio::time::sleep(delay).await;
            }
            if Instant::now() >= deadline {
                self.fail_reconnect(
                    "the daemon connection could not be re-established before the reconnect window expired",
                );
                return false;
            }
            match establish(&policy.socket_path).await {
                Ok(established) => {
                    self.generation.fetch_add(1, Ordering::SeqCst);
                    {
                        let mut connection = lock(&self.connection);
                        *connection = Some(LinkConnection {
                            writer: established.writer,
                            protocol_version: established.protocol_version,
                            server_capabilities: established.server_capabilities,
                        });
                    }
                    *self.frames.lock().await = Some(established.frames);
                    self.transport.send_replace(LinkTransportState::Connected);
                    return true;
                }
                Err(error) => {
                    let deadline = lock(&self.reconnect_deadline)
                        .unwrap_or_else(|| Instant::now() + policy.window);
                    if Instant::now() >= deadline {
                        let reason =
                            format!("the daemon connection could not be re-established: {error:#}");
                        self.fail_reconnect(&reason);
                        return false;
                    }
                }
            }
        }
    }

    /// Register the response slot and queue the envelope on the writer,
    /// synchronously: commands dispatched one after another reach the
    /// socket in that order. The receiver answers once the response
    /// arrives; it fails when the link closes first.
    pub(crate) fn dispatch(
        &self,
        command: &DaemonCommand,
    ) -> std::result::Result<(String, oneshot::Receiver<DaemonResponse>), DispatchError> {
        let id = format!(
            "{}-{}",
            self.label,
            self.next_request_id.fetch_add(1, Ordering::SeqCst) + 1
        );
        let (tx, rx) = oneshot::channel::<DaemonResponse>();
        let mut connection = lock(&self.connection);
        let Some(current) = connection.as_ref() else {
            return Err(DispatchError::ClosedBeforeSend(anyhow::anyhow!(
                "the daemon connection is closed"
            )));
        };
        let envelope = CommandEnvelopeRef {
            frame_type: DaemonCommandFrameType::Command,
            id: &id,
            protocol: DaemonProtocolInfo {
                name: DAEMON_PROTOCOL_NAME.to_string(),
                version: current.protocol_version,
            },
            client_id: Some(format!("{}:{}", self.label, std::process::id())),
            command,
        };
        let line = match serde_json::to_string(&envelope) {
            Ok(line) => line,
            Err(error) => return Err(DispatchError::Failed(error.into())),
        };
        // Insert and enqueue under the connection lock: a concurrent close
        // either clears this pending slot or fails the enqueue here, so a
        // request never parks behind a dead connection.
        lock(&self.pending).insert(id.clone(), tx);
        let send_failed = connection
            .as_ref()
            .is_some_and(|current| current.writer.send(line).is_err());
        if send_failed {
            lock(&self.pending).remove(&id);
            *connection = None;
            if self.reconnect.is_some() {
                self.begin_reconnect_window();
            } else {
                self.transport.send_replace(LinkTransportState::Failed(
                    "the daemon connection is closed".to_string(),
                ));
            }
            return Err(DispatchError::ClosedBeforeSend(anyhow::anyhow!(
                "the daemon connection is closed"
            )));
        }
        drop(connection);
        Ok((id, rx))
    }
}

/// The wire envelope built from a borrowed command: the dispatch path
/// serializes without cloning a large prompt's payload.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CommandEnvelopeRef<'a> {
    #[serde(rename = "type")]
    frame_type: DaemonCommandFrameType,
    id: &'a str,
    protocol: DaemonProtocolInfo,
    client_id: Option<String>,
    command: &'a DaemonCommand,
}

fn backoff_for(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(16);
    RECONNECT_INITIAL_BACKOFF
        .saturating_mul(1u32 << shift)
        .min(RECONNECT_BACKOFF_MAX)
}

/// Connect one socket and complete its daemon hello handshake, spawning
/// the connection's writer and reader tasks.
async fn establish(socket_path: &Path) -> anyhow::Result<Established> {
    let stream = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        pa_types::platform::transport::connect_transport(socket_path),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timed out connecting to the daemon socket"))??;
    let (reader_half, writer_half) = stream.split();
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();
    let (frame_tx, frame_rx) = mpsc::unbounded_channel::<ReadFrame>();
    let (hello_tx, hello_rx) = oneshot::channel::<Value>();

    tokio::spawn(async move {
        let mut writer = writer_half;
        while let Some(mut line) = line_rx.recv().await {
            if crate::framing::write_json_line(&mut writer, &mut line)
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });
    // The reader only classifies frames; the consumer loop owns the
    // ordering, so a turn's chunks always precede its boundary frames.
    let reader_task = tokio::spawn(async move {
        let mut reader = BufReader::new(reader_half);
        let mut line = String::new();
        let mut hello_tx = Some(hello_tx);
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
                continue;
            };
            match value
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "daemon_hello" => {
                    if let Some(tx) = hello_tx.take() {
                        let _ = tx.send(value);
                    }
                }
                "response" => {
                    let Ok(response) = serde_json::from_value::<DaemonResponse>(value.clone())
                    else {
                        continue;
                    };
                    let _ = frame_tx.send(ReadFrame::Response(response));
                }
                "session_event" => {
                    let _ = frame_tx.send(ReadFrame::Frame(LinkFrame::Event(value)));
                }
                "heartbeats_changed" => {
                    let _ = frame_tx.send(ReadFrame::Frame(LinkFrame::HeartbeatsChanged));
                }
                "session_binding" => {
                    let _ = frame_tx.send(ReadFrame::Frame(LinkFrame::SessionBinding(value)));
                }
                _ => {}
            }
        }
    });

    let hello = match tokio::time::timeout(std::time::Duration::from_secs(3), hello_rx).await {
        Ok(Ok(hello)) => hello,
        Ok(Err(_)) => {
            reader_task.abort();
            anyhow::bail!("the daemon connection closed before the handshake");
        }
        Err(_) => {
            reader_task.abort();
            anyhow::bail!("the daemon did not send its handshake");
        }
    };
    let protocol = hello
        .get("protocol")
        .cloned()
        .and_then(|p| serde_json::from_value::<DaemonProtocolInfo>(p).ok())
        .unwrap_or(DaemonProtocolInfo {
            name: DAEMON_PROTOCOL_NAME.to_string(),
            version: DAEMON_PROTOCOL_VERSION,
        });
    let version = protocol.version.min(DAEMON_PROTOCOL_VERSION);
    let server_capabilities = hello
        .get("serverCapabilities")
        .and_then(Value::as_array)
        .map(|capabilities| {
            capabilities
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<String>>()
        })
        .unwrap_or_default();
    Ok(Established {
        writer: line_tx,
        frames: frame_rx,
        protocol_version: version,
        server_capabilities,
    })
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use pa_types::daemon::DaemonCommandEnvelope;

    pub(crate) struct FakeLink {
        pub(crate) link: Arc<DaemonLink>,
        pub(crate) commands: mpsc::UnboundedReceiver<String>,
        pub(crate) pending: Arc<std::sync::Mutex<HashMap<String, oneshot::Sender<DaemonResponse>>>>,
        _frames_tx: mpsc::UnboundedSender<ReadFrame>,
    }

    pub(crate) fn fake_link_with_capabilities(capabilities: &[&str]) -> FakeLink {
        let (writer, commands) = mpsc::unbounded_channel::<String>();
        let (frames_tx, frames) = mpsc::unbounded_channel();
        let pending = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let link = Arc::new(DaemonLink {
            connection: std::sync::Mutex::new(Some(LinkConnection {
                writer,
                protocol_version: DAEMON_PROTOCOL_VERSION,
                server_capabilities: capabilities
                    .iter()
                    .map(|value| (*value).to_string())
                    .collect(),
            })),
            pending: Arc::clone(&pending),
            frames: Mutex::new(Some(frames)),
            next_request_id: std::sync::atomic::AtomicU64::new(0),
            label: "acp",
            reconnect: None,
            transport: watch::channel(LinkTransportState::Connected).0,
            session_ready: watch::channel(true).0,
            generation: std::sync::atomic::AtomicU64::new(1),
            reconnect_deadline: std::sync::Mutex::new(None),
            reconnect_attempts: std::sync::atomic::AtomicU32::new(0),
        });
        FakeLink {
            link,
            commands,
            pending,
            _frames_tx: frames_tx,
        }
    }

    pub(crate) fn fake_link() -> FakeLink {
        fake_link_with_capabilities(&[])
    }

    impl FakeLink {
        pub(crate) fn take_commands(&mut self) -> mpsc::UnboundedReceiver<String> {
            let (_, replacement) = mpsc::unbounded_channel();
            std::mem::replace(&mut self.commands, replacement)
        }

        pub(crate) async fn expect(
            &mut self,
            respond: impl Fn(DaemonCommand) -> Option<DaemonResponse>,
        ) -> DaemonCommand {
            let line =
                tokio::time::timeout(std::time::Duration::from_secs(2), self.commands.recv())
                    .await
                    .expect("a command arrives")
                    .expect("the link stays open");
            let envelope: DaemonCommandEnvelope = serde_json::from_str(&line).unwrap();
            let id = envelope.id.clone();
            if let Some(response) = respond(envelope.command.clone()) {
                self.pending
                    .lock()
                    .unwrap()
                    .remove(&id)
                    .expect("the round trip is pending")
                    .send(response)
                    .expect("the answer lands");
            }
            envelope.command
        }
    }
}

#[cfg(test)]
mod reconnect_tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    /// One in-process daemon endpoint: greets every accepted connection
    /// with `daemon_hello`, reports each received command on `received`,
    /// and (when `respond`) answers every command envelope with a success
    /// response carrying the connection number. Connections are served one
    /// at a time, like a client link.
    struct TestDaemon {
        task: tokio::task::JoinHandle<()>,
        socket: PathBuf,
    }

    struct TestDaemonHarness {
        daemon: TestDaemon,
        received: mpsc::UnboundedReceiver<String>,
        connections: mpsc::UnboundedReceiver<u64>,
    }

    async fn bind_test_listener(
        socket: &Path,
    ) -> Box<dyn pa_types::platform::transport::TransportListener> {
        let mut last_error = None;
        for _ in 0..100 {
            match pa_types::platform::transport::bind_transport(socket).await {
                Ok(listener) => return listener,
                Err(error) => {
                    last_error = Some(error);
                    #[cfg(unix)]
                    let _ = std::fs::remove_file(socket);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        panic!("bind the test daemon socket: {last_error:?}");
    }

    async fn start_test_daemon(socket: PathBuf, respond: bool) -> TestDaemonHarness {
        let listener = bind_test_listener(&socket).await;
        let (received_tx, received) = mpsc::unbounded_channel();
        let (connections_tx, connections) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut connection_id = 0u64;
            loop {
                let Ok(stream) = listener.accept().await else {
                    return;
                };
                connection_id += 1;
                let _ = connections_tx.send(connection_id);
                let (reader, mut writer) = stream.split();
                let hello = format!(
                    "{{\"type\":\"daemon_hello\",\"protocol\":{{\"name\":\"{DAEMON_PROTOCOL_NAME}\",\"version\":{DAEMON_PROTOCOL_VERSION}}}}}\n"
                );
                if writer.write_all(hello.as_bytes()).await.is_err()
                    || writer.flush().await.is_err()
                {
                    continue;
                }
                let mut reader = BufReader::new(reader);
                loop {
                    let mut line = String::new();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
                        continue;
                    };
                    let Some(id) = value.get("id").and_then(Value::as_str) else {
                        continue;
                    };
                    let command = value
                        .get("command")
                        .and_then(|command| command.get("type"))
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    let _ = received_tx.send(command.clone());
                    if !respond {
                        continue;
                    }
                    let response = json!({
                        "type": "response",
                        "id": id,
                        "command": command,
                        "success": true,
                        "data": { "connection": connection_id },
                    });
                    let mut out = serde_json::to_string(&response).expect("serialize response");
                    out.push('\n');
                    if writer.write_all(out.as_bytes()).await.is_err() {
                        break;
                    }
                    let _ = writer.flush().await;
                }
            }
        });
        TestDaemonHarness {
            daemon: TestDaemon { task, socket },
            received,
            connections,
        }
    }

    impl TestDaemon {
        async fn stop(self) {
            self.task.abort();
            let _ = self.task.await;
            #[cfg(unix)]
            let _ = std::fs::remove_file(&self.socket);
            #[cfg(not(unix))]
            let _ = self.socket;
        }
    }

    fn list_command() -> DaemonCommand {
        DaemonCommand::List {
            id: None,
            all: None,
            cwd: None,
            session_dir: None,
            include_client_owned: None,
            rest: serde_json::Map::default(),
        }
    }

    #[test]
    fn dispatch_writes_the_camel_case_client_id_envelope() {
        let mut fake = test_support::fake_link();
        let (_id, _rx) = fake
            .link
            .dispatch(&list_command())
            .expect("the fake link dispatches");
        let line = fake
            .take_commands()
            .try_recv()
            .expect("the envelope is queued");
        let value: Value = serde_json::from_str(&line).expect("envelope JSON");
        assert_eq!(
            value["clientId"],
            json!(format!("acp:{}", std::process::id())),
            "the supervisor reads the camelCase clientId: {value}"
        );
        assert!(value.get("client_id").is_none(), "{value}");
        assert_eq!(value["type"], "command", "{value}");
    }

    #[tokio::test]
    async fn reconnecting_link_reconnects_then_waits_for_the_session_gate() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), true).await;
        let TestDaemonHarness {
            daemon: first_daemon,
            mut received,
            mut connections,
        } = first;
        let link = Arc::new(
            DaemonLink::connect_reconnecting(&socket, "acp", Duration::from_secs(5))
                .await
                .expect("connect"),
        );
        let (reconnected_tx, mut reconnected) = mpsc::unbounded_channel();
        let driver = tokio::spawn({
            let link = Arc::clone(&link);
            async move {
                while let Some(frame) = link.next_frame().await {
                    if matches!(frame, LinkFrame::Reconnected) {
                        let _ = reconnected_tx.send(());
                    }
                }
            }
        });
        assert_eq!(connections.recv().await, Some(1));
        let response = link.request(list_command()).await.expect("first request");
        assert_eq!(response.data.expect("data")["connection"], 1);
        assert_eq!(received.recv().await.as_deref(), Some("list"));

        first_daemon.stop().await;
        let second = start_test_daemon(socket.clone(), true).await;
        let TestDaemonHarness {
            daemon: second_daemon,
            received: mut second_received,
            connections: mut second_connections,
        } = second;
        tokio::time::timeout(Duration::from_secs(5), reconnected.recv())
            .await
            .expect("reconnect settles")
            .expect("the link reports the fresh connection");
        assert_eq!(second_connections.recv().await, Some(1));
        let generation = link.generation();
        assert!(generation > 1, "the generation advanced on reconnect");

        // A session-scoped request waits for the owner's re-attach (the
        // session gate) instead of reaching the fresh daemon early.
        let pending = tokio::spawn({
            let link = Arc::clone(&link);
            async move { link.request(list_command()).await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), second_received.recv())
                .await
                .is_err(),
            "a gated request must not reach the daemon before the session gate opens"
        );
        link.open_session_gate(generation);
        let response = tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("request settles")
            .expect("request task")
            .expect("request succeeds after reconnect");
        assert_eq!(response.data.expect("data")["connection"], 1);
        assert_eq!(second_received.recv().await.as_deref(), Some("list"));
        driver.abort();
        second_daemon.stop().await;
    }

    #[tokio::test]
    async fn reconnecting_link_fails_an_in_flight_request_without_replaying_it() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), false).await;
        let TestDaemonHarness {
            daemon: first_daemon,
            mut received,
            mut connections,
        } = first;
        let link = Arc::new(
            DaemonLink::connect_reconnecting(&socket, "acp", Duration::from_secs(5))
                .await
                .expect("connect"),
        );
        assert_eq!(connections.recv().await, Some(1));
        let next = tokio::spawn({
            let link = Arc::clone(&link);
            async move { link.next_frame().await }
        });
        let in_flight = tokio::spawn({
            let link = Arc::clone(&link);
            async move { link.request(list_command()).await }
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), received.recv())
                .await
                .expect("command arrives")
                .as_deref(),
            Some("list")
        );

        first_daemon.stop().await;
        let error = tokio::time::timeout(Duration::from_secs(5), in_flight)
            .await
            .expect("in-flight request settles")
            .expect("request task")
            .expect_err("the lost response fails the request");
        assert_eq!(
            error.to_string(),
            "the daemon connection closed mid-request"
        );

        let second = start_test_daemon(socket.clone(), true).await;
        let TestDaemonHarness {
            daemon: second_daemon,
            received: mut second_received,
            connections: mut second_connections,
        } = second;
        let frame = tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .expect("reconnect settles")
            .expect("next_frame task");
        assert!(matches!(frame, Some(LinkFrame::Reconnected)));
        assert_eq!(second_connections.recv().await, Some(1));
        // The command whose outcome was unknown was never replayed.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), second_received.recv())
                .await
                .is_err(),
            "an in-flight request must never be replayed after reconnect"
        );
        second_daemon.stop().await;
    }

    #[tokio::test]
    async fn reconnecting_link_fails_after_the_window_with_a_classified_reason() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), true).await;
        let TestDaemonHarness {
            daemon: first_daemon,
            mut connections,
            ..
        } = first;
        let link = DaemonLink::connect_reconnecting(&socket, "acp", Duration::from_millis(250))
            .await
            .expect("connect");
        assert_eq!(connections.recv().await, Some(1));
        first_daemon.stop().await;
        let frame = tokio::time::timeout(Duration::from_secs(5), link.next_frame())
            .await
            .expect("the reconnect window settles");
        assert!(frame.is_none(), "no frame after the window expired");
        let reason = link.failure_reason().expect("a recorded failure reason");
        assert!(
            reason.starts_with("the daemon connection could not be re-established"),
            "unexpected failure reason: {reason}"
        );
        let error = link
            .request(list_command())
            .await
            .expect_err("a request after the window fails fast");
        assert!(
            error
                .to_string()
                .starts_with("the daemon connection could not be re-established"),
            "unexpected request error: {error}"
        );
    }

    #[tokio::test]
    async fn one_shot_link_keeps_dispatching_closed_after_socket_loss() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), true).await;
        let TestDaemonHarness {
            daemon: first_daemon,
            mut connections,
            ..
        } = first;
        let link = DaemonLink::connect(&socket, "a2a").await.expect("connect");
        assert_eq!(connections.recv().await, Some(1));
        first_daemon.stop().await;
        let frame = tokio::time::timeout(Duration::from_secs(5), link.next_frame())
            .await
            .expect("the close settles");
        assert!(frame.is_none());
        let error = link
            .request(list_command())
            .await
            .expect_err("the one-shot link stays closed");
        assert_eq!(error.to_string(), "the daemon connection is closed");
    }
}
