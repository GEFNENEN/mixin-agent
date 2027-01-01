//! Client connection to the daemon supervisor socket.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use pa_types::daemon::{
    DaemonCommand, DaemonCommandFrameType, DaemonProtocolInfo, DaemonResponse,
    DAEMON_PROTOCOL_NAME, DAEMON_PROTOCOL_VERSION,
};
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{
    mpsc, oneshot, watch, Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
};
use tokio::time::Instant;

/// Response timeout for session-scoped commands.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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
    SessionBinding(SessionBindingFrame),
    /// A reconnecting link opened a fresh daemon connection after its
    /// previous one closed. The owner restores its attached session state
    /// and calls `open_session_gate` before session-scoped requests are
    /// dispatched again.
    Reconnected {
        generation: u64,
        deadline: Instant,
    },
}

/// Keep a delivered move outstanding from the socket reader until the
/// consumer has applied it. Selecting a worker takes the exclusive side
/// through enqueue or commit, never while awaiting a response.
pub(crate) struct SessionBindingFrame {
    frame: Value,
    pending: OwnedRwLockReadGuard<()>,
}

impl std::ops::Deref for SessionBindingFrame {
    type Target = Value;

    fn deref(&self) -> &Value {
        &self.frame
    }
}

impl ReadFrame {
    async fn binding(frame: Value, bindings: Arc<RwLock<()>>) -> Self {
        Self::Frame(LinkFrame::SessionBinding(SessionBindingFrame {
            frame,
            pending: bindings.read_owned().await,
        }))
    }
}

/// The same deadline and backoff survive sockets that close before Attach succeeds.
#[derive(Clone, Copy, Debug)]
struct Recovery {
    generation: u64,
    deadline: Instant,
    attempts: u32,
}

/// Published under the connection lock. Only a restored session accepts normal
/// commands; a restore may only send on the socket that started it.
#[derive(Clone, Debug)]
enum LinkTransportState {
    Ready(u64),
    Reconnecting(Recovery),
    Restoring(Recovery),
    Failed(String),
}

#[derive(Clone, Copy)]
pub(crate) enum RequestTarget {
    /// Work already addressed to a worker, including Attach and cleanup.
    Session,
    /// Select the current binding, without waiting for a move to settle.
    Binding,
    Prompt(u64),
    Restore(u64),
}

/// One live socket connection: the writer queue plus the negotiated
/// protocol metadata. Swapped on every reconnect.
struct LinkConnection {
    writer: mpsc::UnboundedSender<String>,
    bindings: Arc<RwLock<()>>,
    protocol_version: u64,
    server_capabilities: Vec<String>,
}

impl LinkConnection {
    // The frame consumer needs ACP state, which the caller may already hold.
    // Never wait here. An unsent prompt can re-resolve outside both locks.
    fn try_binding_commit(&self) -> anyhow::Result<OwnedRwLockWriteGuard<()>> {
        Arc::clone(&self.bindings)
            .try_write_owned()
            .map_err(|_| DaemonConnectionError::BindingPending.into())
    }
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
    bindings: Arc<RwLock<()>>,
    frames: mpsc::UnboundedReceiver<ReadFrame>,
    protocol_version: u64,
    server_capabilities: Vec<String>,
}

/// Only a command rejected before entering the writer can be dispatched later.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DaemonConnectionError {
    #[error("a daemon session binding update is pending")]
    BindingPending,
    #[error("the daemon connection is closed")]
    ClosedBeforeSend,
    #[error("the daemon connection closed mid-request")]
    LostResponse,
    #[error("timed out waiting for the daemon response")]
    ResponseTimeout,
    #[error("{0}")]
    Failed(String),
}

/// A client connection to the supervisor socket: JSONL command envelopes
/// out, responses matched by id, session events forwarded raw.
pub(crate) struct DaemonLink {
    shared: Arc<LinkState>,
    /// A load or re-host owns subscriptions on one socket only. Its nested
    /// requests, including cleanup, must never escape to a new connection.
    session_generation: Option<u64>,
}

struct LinkState {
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
        Self {
            session_generation: None,
            shared: Arc::new(LinkState {
                connection: StdMutex::new(Some(LinkConnection {
                    writer: established.writer,
                    bindings: established.bindings,
                    protocol_version: established.protocol_version,
                    server_capabilities: established.server_capabilities,
                })),
                pending: Arc::new(StdMutex::new(HashMap::new())),
                frames: Mutex::new(Some(established.frames)),
                next_request_id: AtomicU64::new(0),
                label,
                reconnect,
                transport: watch::channel(LinkTransportState::Ready(1)).0,
            }),
        }
    }

    /// Pin only the socket: a re-host Attach can itself be processing a move.
    pub(crate) fn pin_session(&self) -> anyhow::Result<Arc<Self>> {
        let _connection = lock(&self.shared.connection);
        let generation = self.check_target(RequestTarget::Session)?;
        Ok(Arc::new(Self {
            shared: Arc::clone(&self.shared),
            session_generation: Some(generation),
        }))
    }

    pub(crate) fn pinned_generation(&self) -> Option<u64> {
        self.session_generation
    }

    /// A load commits under the same socket and binding fences as dispatch.
    /// Callers take their session lock first and never await in `commit`.
    pub(crate) fn on_ready_session<T>(&self, commit: impl FnOnce(u64) -> T) -> anyhow::Result<T> {
        let connection = lock(&self.shared.connection);
        let generation = self.check_target(RequestTarget::Binding)?;
        let _binding = connection
            .as_ref()
            .ok_or(DaemonConnectionError::ClosedBeforeSend)?
            .try_binding_commit()?;
        Ok(commit(generation))
    }

    /// The next event or broadcast frame, in wire order. Responses are
    /// handed to their waiters in order. On socket loss, pending requests
    /// fail; a reconnecting link yields `Reconnected` on a fresh socket.
    /// `None` is terminal. One consumer task calls this.
    pub(crate) async fn next_frame(&self) -> Option<LinkFrame> {
        loop {
            let received = {
                let mut frames = self.shared.frames.lock().await;
                let receiver = frames.as_mut()?;
                receiver.recv().await
            };
            match received {
                Some(ReadFrame::Response(response)) => {
                    let id = response.id.clone().unwrap_or_default();
                    if let Some(tx) = lock(&self.shared.pending).remove(&id) {
                        let _ = tx.send(response);
                    }
                }
                // A failed writer can retire a socket while the reader still
                // has moves buffered. Each socket owns a distinct binding lock.
                Some(ReadFrame::Frame(LinkFrame::SessionBinding(ref moved)))
                    if lock(&self.shared.connection)
                        .as_ref()
                        .is_none_or(|current| {
                            !Arc::ptr_eq(
                                &current.bindings,
                                OwnedRwLockReadGuard::rwlock(&moved.pending),
                            )
                        }) => {}
                Some(ReadFrame::Frame(frame)) => return Some(frame),
                None => {
                    let recovery = self.connection_died(&mut lock(&self.shared.connection))?;
                    return self.reconnect_now(recovery).await;
                }
            }
        }
    }

    /// Control and cleanup work belongs to the current session. Never queue it
    /// behind recovery: the host may be closing, cancelling or awaiting EOF.
    pub(crate) async fn request(&self, command: DaemonCommand) -> anyhow::Result<DaemonResponse> {
        self.request_on(command, RequestTarget::Session).await
    }

    pub(crate) async fn request_on(
        &self,
        command: DaemonCommand,
        target: RequestTarget,
    ) -> anyhow::Result<DaemonResponse> {
        self.receive_response(self.dispatch_to(&command, target)?)
            .await
    }

    /// Whether the linked daemon advertised `capability` in its hello: the
    /// gate for capability-scoped worker commands.
    pub(crate) fn supports_server_capability(&self, capability: &str) -> bool {
        lock(&self.shared.connection)
            .as_ref()
            .is_some_and(|connection| {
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

    /// Turn-long commands have no fixed cap. The response or a link close
    /// ends the wait, never a retry after enqueue.
    pub(crate) async fn receive_until_close(
        response: oneshot::Receiver<DaemonResponse>,
    ) -> anyhow::Result<DaemonResponse> {
        response
            .await
            .map_err(|_| DaemonConnectionError::LostResponse.into())
    }

    /// Only a new prompt waits for recovery. Resolve its active id after this
    /// wait and check the returned generation again at dispatch.
    pub(crate) async fn wait_session_ready(&self) -> anyhow::Result<u64> {
        let mut state = self.shared.transport.subscribe();
        loop {
            let ready = {
                let connection = lock(&self.shared.connection);
                match &*state.borrow_and_update() {
                    LinkTransportState::Ready(generation) => {
                        let socket = connection
                            .as_ref()
                            .ok_or(DaemonConnectionError::ClosedBeforeSend)?;
                        Some((*generation, Arc::clone(&socket.bindings)))
                    }
                    LinkTransportState::Failed(reason) => {
                        return Err(DaemonConnectionError::Failed(reason.clone()).into());
                    }
                    LinkTransportState::Restoring(_) | LinkTransportState::Reconnecting(_) => None,
                }
            };
            if let Some((generation, bindings)) = ready {
                // A queued move can close a previously ready gate. Drop both
                // locks before waiting; dispatch rechecks after id resolution.
                tokio::select! {
                    biased;
                    _ = state.changed() => continue,
                    _ = bindings.write() => return Ok(generation),
                }
            }
            state
                .changed()
                .await
                .map_err(|_| DaemonConnectionError::ClosedBeforeSend)?;
        }
    }

    pub(crate) fn failure_reason(&self) -> Option<String> {
        match &*self.shared.transport.borrow() {
            LinkTransportState::Failed(reason) => Some(reason.clone()),
            LinkTransportState::Ready(_)
            | LinkTransportState::Reconnecting(_)
            | LinkTransportState::Restoring(_) => None,
        }
    }

    pub(crate) fn restoring(&self, generation: u64) -> bool {
        matches!(*self.shared.transport.borrow(), LinkTransportState::Restoring(recovery) if recovery.generation == generation)
    }

    /// Wait for a same-generation restore to reopen the gate. A different
    /// generation, a closed link, or a failed restore retires the caller.
    pub(crate) async fn wait_restore_generation(&self, generation: u64) -> anyhow::Result<()> {
        let mut transport = self.shared.transport.subscribe();
        loop {
            {
                let connection = lock(&self.shared.connection);
                match &*transport.borrow_and_update() {
                    LinkTransportState::Ready(current)
                        if *current == generation && connection.is_some() =>
                    {
                        return Ok(());
                    }
                    LinkTransportState::Restoring(recovery)
                        if recovery.generation == generation => {}
                    LinkTransportState::Failed(reason) => {
                        return Err(DaemonConnectionError::Failed(reason.clone()).into());
                    }
                    _ => return Err(DaemonConnectionError::ClosedBeforeSend.into()),
                }
            }
            transport
                .changed()
                .await
                .map_err(|_| DaemonConnectionError::ClosedBeforeSend)?;
        }
    }

    /// Wait for already classified moves without holding ACP or connection
    /// state. A retired socket cannot authorize a read on its replacement.
    pub(crate) async fn begin_binding_commit(
        &self,
        target: RequestTarget,
    ) -> anyhow::Result<OwnedRwLockWriteGuard<()>> {
        let mut transport = self.shared.transport.subscribe();
        let bindings = {
            let connection = lock(&self.shared.connection);
            self.check_target(target)?;
            Arc::clone(
                &connection
                    .as_ref()
                    .ok_or(DaemonConnectionError::ClosedBeforeSend)?
                    .bindings,
            )
        };
        tokio::select! {
            biased;
            _ = transport.changed() => Err(DaemonConnectionError::ClosedBeforeSend.into()),
            guard = bindings.write_owned() => Ok(guard),
        }
    }

    /// A restored worker can move just after its Attach was committed. Close
    /// the same socket's gate again before publishing its replacement to ACP.
    /// Only the caller that closes the gate owns the new restore loop.
    pub(crate) fn resume_session_restore(&self, generation: u64, deadline: Instant) -> bool {
        let _connection = lock(&self.shared.connection);
        if !matches!(*self.shared.transport.borrow(), LinkTransportState::Ready(current) if current == generation)
        {
            return false;
        }
        self.shared
            .transport
            .send_replace(LinkTransportState::Restoring(Recovery {
                generation,
                deadline,
                attempts: 0,
            }));
        true
    }

    /// Commit the owner's binding and open the gate as one operation. The
    /// owner already holds its session lock; never await inside `commit`.
    pub(crate) fn open_session_gate(&self, generation: u64, commit: impl FnOnce()) {
        let _connection = lock(&self.shared.connection);
        if self.restoring(generation) {
            commit();
            self.shared
                .transport
                .send_replace(LinkTransportState::Ready(generation));
        }
    }

    /// Only the owner of the current, unfinished restore can signal fatal loss.
    pub(crate) fn fail_reconnect(&self, generation: u64, reason: &str) -> bool {
        let mut connection = lock(&self.shared.connection);
        if !self.restoring(generation) {
            return false;
        }
        *connection = None;
        lock(&self.shared.pending).clear();
        self.shared
            .transport
            .send_replace(LinkTransportState::Failed(reason.to_string()));
        true
    }

    /// `next_frame` removes the request before delivering any later event,
    /// even when the response waiter has not yet resumed.
    pub(crate) fn response_pending(&self, id: &str) -> bool {
        lock(&self.shared.pending).contains_key(id)
    }

    /// Wait only after releasing the session lock used to select and enqueue
    /// the command. Once enqueued, even a lost reply must never cause replay.
    pub(crate) async fn receive_response(
        &self,
        (id, rx): (String, oneshot::Receiver<DaemonResponse>),
    ) -> anyhow::Result<DaemonResponse> {
        tokio::time::timeout(REQUEST_TIMEOUT, rx)
            .await
            .map_err(|_| {
                lock(&self.shared.pending).remove(&id);
                DaemonConnectionError::ResponseTimeout
            })?
            .map_err(|_| DaemonConnectionError::LostResponse.into())
    }

    /// Reader EOF and a closed writer retire the same connection once. The
    /// reader owns reconnect, even when a failed enqueue noticed loss first.
    fn connection_died(&self, connection: &mut Option<LinkConnection>) -> Option<Recovery> {
        if connection.take().is_some() {
            lock(&self.shared.pending).clear();
        }
        let Some(policy) = &self.shared.reconnect else {
            self.shared
                .transport
                .send_replace(LinkTransportState::Failed(
                    DaemonConnectionError::ClosedBeforeSend.to_string(),
                ));
            return None;
        };
        let recovery = match *self.shared.transport.borrow() {
            LinkTransportState::Ready(generation) => Recovery {
                generation,
                deadline: Instant::now() + policy.window,
                attempts: 0,
            },
            LinkTransportState::Restoring(recovery) => recovery,
            LinkTransportState::Reconnecting(recovery) => return Some(recovery),
            LinkTransportState::Failed(_) => return None,
        };
        self.shared
            .transport
            .send_replace(LinkTransportState::Reconnecting(recovery));
        Some(recovery)
    }

    /// A single window covers backoff, connect, handshake and session restore.
    async fn reconnect_now(&self, mut recovery: Recovery) -> Option<LinkFrame> {
        let policy = self.shared.reconnect.as_ref()?;
        let deadline = recovery.deadline;
        let connect = async {
            loop {
                if recovery.attempts > 0 {
                    tokio::time::sleep(backoff_for(recovery.attempts)).await;
                }
                recovery.attempts += 1;
                if let Ok(established) = establish(&policy.socket_path).await {
                    break established;
                }
            }
        };
        let Ok(established) = tokio::time::timeout_at(deadline, connect).await else {
            self.shared.transport.send_replace(LinkTransportState::Failed(
                "the daemon connection could not be re-established before the reconnect window expired".to_string(),
            ));
            return None;
        };
        *self.shared.frames.lock().await = Some(established.frames);
        let mut connection = lock(&self.shared.connection);
        *connection = Some(LinkConnection {
            writer: established.writer,
            bindings: established.bindings,
            protocol_version: established.protocol_version,
            server_capabilities: established.server_capabilities,
        });
        recovery.generation += 1;
        self.shared
            .transport
            .send_replace(LinkTransportState::Restoring(recovery));
        Some(LinkFrame::Reconnected {
            generation: recovery.generation,
            deadline,
        })
    }

    /// Register the response slot and queue the envelope on the writer,
    /// synchronously: commands dispatched one after another reach the
    /// socket in that order. The receiver answers once the response
    /// arrives; it fails when the link closes first.
    pub(crate) fn dispatch(
        &self,
        command: &DaemonCommand,
    ) -> anyhow::Result<(String, oneshot::Receiver<DaemonResponse>)> {
        self.dispatch_to(command, RequestTarget::Session)
    }

    fn check_target(&self, target: RequestTarget) -> anyhow::Result<u64> {
        let generation = match &*self.shared.transport.borrow() {
            LinkTransportState::Ready(current) => match target {
                RequestTarget::Binding | RequestTarget::Session => Some(*current),
                RequestTarget::Prompt(generation) => (generation == *current).then_some(generation),
                RequestTarget::Restore(_) => None,
            },
            LinkTransportState::Restoring(recovery) => {
                matches!(target, RequestTarget::Restore(generation) if generation == recovery.generation)
                    .then_some(recovery.generation)
            }
            LinkTransportState::Reconnecting(_) => None,
            LinkTransportState::Failed(reason) => {
                return Err(DaemonConnectionError::Failed(reason.clone()).into());
            }
        };
        generation
            .filter(|current| {
                self.session_generation
                    .is_none_or(|pinned| pinned == *current)
            })
            .ok_or_else(|| DaemonConnectionError::ClosedBeforeSend.into())
    }

    pub(crate) fn dispatch_to(
        &self,
        command: &DaemonCommand,
        target: RequestTarget,
    ) -> anyhow::Result<(String, oneshot::Receiver<DaemonResponse>)> {
        self.dispatch_with_binding_guard(command, target, None)
    }

    /// Enqueue after waiting for a pending binding update. The caller keeps
    /// this guard through its session recheck, so readers cannot repeatedly
    /// overtake a turn before the command enters the writer queue.
    pub(crate) fn dispatch_after_binding(
        &self,
        command: &DaemonCommand,
        target: RequestTarget,
        binding: OwnedRwLockWriteGuard<()>,
    ) -> anyhow::Result<(String, oneshot::Receiver<DaemonResponse>)> {
        self.dispatch_with_binding_guard(command, target, Some(binding))
    }

    fn dispatch_with_binding_guard(
        &self,
        command: &DaemonCommand,
        target: RequestTarget,
        binding: Option<OwnedRwLockWriteGuard<()>>,
    ) -> anyhow::Result<(String, oneshot::Receiver<DaemonResponse>)> {
        let mut connection = lock(&self.shared.connection);
        self.check_target(target)?;
        let Some(current) = connection.as_ref() else {
            return Err(DaemonConnectionError::ClosedBeforeSend.into());
        };
        let id = format!(
            "{}-{}",
            self.shared.label,
            self.shared.next_request_id.fetch_add(1, Ordering::SeqCst) + 1
        );
        let envelope = CommandEnvelopeRef {
            frame_type: DaemonCommandFrameType::Command,
            id: &id,
            protocol: DaemonProtocolInfo {
                name: DAEMON_PROTOCOL_NAME.to_string(),
                version: current.protocol_version,
            },
            client_id: Some(format!("{}:{}", self.shared.label, std::process::id())),
            command,
        };
        let line = serde_json::to_string(&envelope)?;
        let _binding = match target {
            RequestTarget::Binding | RequestTarget::Prompt(_) => Some(match binding {
                Some(binding) => {
                    if !Arc::ptr_eq(&current.bindings, OwnedRwLockWriteGuard::rwlock(&binding)) {
                        return Err(DaemonConnectionError::ClosedBeforeSend.into());
                    }
                    binding
                }
                None => current.try_binding_commit()?,
            }),
            RequestTarget::Session | RequestTarget::Restore(_) => None,
        };
        let (tx, rx) = oneshot::channel();
        // The gate/generation check, registration and enqueue all hold the
        // connection lock. A concurrent close cannot strand a pending request.
        lock(&self.shared.pending).insert(id.clone(), tx);
        if current.writer.send(line).is_err() {
            self.connection_died(&mut connection);
            return Err(DaemonConnectionError::ClosedBeforeSend.into());
        }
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

pub(crate) fn backoff_for(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(16);
    RECONNECT_INITIAL_BACKOFF
        .saturating_mul(1u32 << shift)
        .min(RECONNECT_BACKOFF_MAX)
}

/// Connect one socket and complete its daemon hello handshake, spawning
/// the connection's writer and reader tasks.
async fn establish(socket_path: &Path) -> anyhow::Result<Established> {
    let stream = tokio::time::timeout(
        Duration::from_secs(3),
        pa_types::platform::transport::connect_transport(socket_path),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timed out connecting to the daemon socket"))??;
    let (reader_half, writer_half) = stream.split();
    handshake(reader_half, writer_half).await
}

async fn handshake(
    reader_half: Box<dyn pa_types::platform::transport::AsyncReadHalf>,
    writer_half: Box<dyn pa_types::platform::transport::AsyncWriteHalf>,
) -> anyhow::Result<Established> {
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();
    let (frame_tx, frame_rx) = mpsc::unbounded_channel::<ReadFrame>();
    let (hello_tx, hello_rx) = oneshot::channel::<Value>();
    let bindings = Arc::new(RwLock::new(()));
    let reader_bindings = Arc::clone(&bindings);

    let mut writer_task = tokio::spawn(async move {
        let mut writer = writer_half;
        while let Some(mut line) = line_rx.recv().await {
            if crate::framing::write_json_line(&mut writer, &mut line)
                .await
                .is_err()
            {
                return;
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
            tokio::select! {
                // Dropping a handshake at the reconnect deadline must also
                // stop this reader, even if the peer never sends its hello.
                () = frame_tx.closed() => break,
                // A broken write half need not be followed by a read EOF.
                _ = &mut writer_task => break,
                read = reader.read_line(&mut line) => match read {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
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
                    let _ = frame_tx
                        .send(ReadFrame::binding(value, Arc::clone(&reader_bindings)).await);
                }
                _ => {}
            }
        }
    });

    let hello = match tokio::time::timeout(Duration::from_secs(3), hello_rx).await {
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
        bindings,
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
        frames_tx: mpsc::UnboundedSender<ReadFrame>,
    }

    pub(crate) fn fake_link_with_capabilities(capabilities: &[&str]) -> FakeLink {
        let (writer, commands) = mpsc::unbounded_channel::<String>();
        let (frames_tx, frames) = mpsc::unbounded_channel();
        let link = Arc::new(DaemonLink::from_established(
            Established {
                writer,
                bindings: Arc::default(),
                frames,
                protocol_version: DAEMON_PROTOCOL_VERSION,
                server_capabilities: capabilities
                    .iter()
                    .map(|value| (*value).to_string())
                    .collect(),
            },
            "acp",
            None,
        ));
        let pending = Arc::clone(&link.shared.pending);
        FakeLink {
            link,
            commands,
            pending,
            frames_tx,
        }
    }

    pub(crate) fn fake_link() -> FakeLink {
        fake_link_with_capabilities(&[])
    }

    impl FakeLink {
        pub(crate) async fn queue_binding(&self, frame: Value) {
            let bindings = Arc::clone(
                &lock(&self.link.shared.connection)
                    .as_ref()
                    .unwrap()
                    .bindings,
            );
            self.frames_tx
                .send(ReadFrame::binding(frame, bindings).await)
                .unwrap();
        }

        /// Swap the writer before the task that owns the last reply resumes.
        pub(crate) fn reconnect(&mut self, generation: u64) {
            let (writer, commands) = mpsc::unbounded_channel();
            let mut connection = lock(&self.link.shared.connection);
            let socket = connection.as_mut().unwrap();
            socket.writer = writer;
            socket.bindings = Arc::default();
            self.commands = commands;
            self.link
                .shared
                .transport
                .send_replace(LinkTransportState::Restoring(Recovery {
                    generation,
                    deadline: Instant::now() + RECONNECT_WINDOW,
                    attempts: 1,
                }));
        }

        pub(crate) fn take_commands(&mut self) -> mpsc::UnboundedReceiver<String> {
            let (_, replacement) = mpsc::unbounded_channel();
            std::mem::replace(&mut self.commands, replacement)
        }

        pub(crate) async fn expect(
            &mut self,
            respond: impl Fn(DaemonCommand) -> Option<DaemonResponse>,
        ) -> DaemonCommand {
            let line = tokio::time::timeout(Duration::from_secs(2), self.commands.recv())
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
        let first = start_test_daemon(socket.clone(), /*respond*/ true).await;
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
                    if let LinkFrame::Reconnected { generation, .. } = frame {
                        let _ = reconnected_tx.send(generation);
                    }
                }
            }
        });
        assert_eq!(connections.recv().await, Some(1));
        let response = link.request(list_command()).await.expect("first request");
        assert_eq!(response.data.expect("data")["connection"], 1);
        assert_eq!(received.recv().await.as_deref(), Some("list"));

        first_daemon.stop().await;
        let second = start_test_daemon(socket.clone(), /*respond*/ true).await;
        let stale = tokio::time::timeout(Duration::from_secs(5), reconnected.recv())
            .await
            .expect("reconnect settles")
            .expect("the link reports the fresh connection");
        // Restart again before the first restore finished. Its timeout must
        // not close the third socket or fail the prompt waiting on its gate.
        second.daemon.stop().await;
        let TestDaemonHarness {
            daemon: third_daemon,
            received: mut third_received,
            ..
        } = start_test_daemon(socket, /*respond*/ true).await;
        let generation = tokio::time::timeout(Duration::from_secs(5), reconnected.recv())
            .await
            .expect("second reconnect settles")
            .expect("next generation");
        let mut pending = std::pin::pin!(async {
            let ready = link.wait_session_ready().await?;
            let (_, response) = link.dispatch_to(&list_command(), RequestTarget::Prompt(ready))?;
            DaemonLink::receive_until_close(response).await
        });
        assert!(futures::poll!(&mut pending).is_pending());
        assert!(!link.fail_reconnect(stale, "stale restore timeout"));
        link.open_session_gate(stale, || panic!("stale restore committed"));
        assert!(futures::poll!(&mut pending).is_pending());
        link.open_session_gate(generation, || {});
        let response = tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("request settles")
            .expect("request succeeds after reconnect");
        assert_eq!(response.data.expect("data")["connection"], 1);
        assert_eq!(third_received.recv().await.as_deref(), Some("list"));
        driver.abort();
        third_daemon.stop().await;
    }

    #[tokio::test]
    async fn reconnecting_link_fails_an_in_flight_request_without_replaying_it() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), /*respond*/ false).await;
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

        let second = start_test_daemon(socket.clone(), /*respond*/ true).await;
        let TestDaemonHarness {
            daemon: second_daemon,
            received: mut second_received,
            connections: mut second_connections,
        } = second;
        let frame = tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .expect("reconnect settles")
            .expect("next_frame task");
        let Some(LinkFrame::Reconnected { generation, .. }) = frame else {
            panic!("expected a new connection");
        };
        assert_eq!(second_connections.recv().await, Some(1));
        // A distinct command is a wire-order barrier, not a sleep. The
        // command whose outcome was unknown must not precede it.
        link.open_session_gate(generation, || {});
        let _pending = link
            .dispatch(&DaemonCommand::GetSessionStats {
                id: None,
                active_session_id: "session".to_string(),
                rest: serde_json::Map::default(),
            })
            .expect("dispatch the barrier");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), second_received.recv())
                .await
                .expect("the barrier arrives")
                .as_deref(),
            Some("get_session_stats")
        );
        second_daemon.stop().await;
    }

    #[tokio::test]
    async fn reconnecting_link_fails_after_the_window_with_a_classified_reason() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), /*respond*/ true).await;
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

    #[tokio::test(start_paused = true)]
    async fn a_failed_writer_retires_pending_requests_even_if_the_reader_stays_open() {
        let (reader, mut peer_writer) = tokio::io::duplex(256);
        let (writer, peer_reader) = tokio::io::duplex(256);
        peer_writer
            .write_all(b"{\"type\":\"daemon_hello\"}\n")
            .await
            .unwrap();
        let established = handshake(Box::new(reader), Box::new(writer)).await.unwrap();
        let link = DaemonLink::from_established(established, "acp", None);
        drop(peer_reader);
        let (_, reply) = link.dispatch(&list_command()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), link.next_frame())
                .await
                .expect("writer loss must wake the reader")
                .is_none()
        );
        assert!(reply.await.is_err());
    }

    #[tokio::test]
    async fn one_shot_link_keeps_dispatching_closed_after_socket_loss() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let socket = dir.path().join("daemon.sock");
        let first = start_test_daemon(socket.clone(), /*respond*/ true).await;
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
