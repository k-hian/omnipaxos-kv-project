use crate::{configs::ClientConfig, data_collection::ClientData, network::Network};
use chrono::Utc;
use log::*;
use omnipaxos_kv::common::{kv::*, messages::*};
use rand::Rng;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::interval;

use axum::{extract::State, routing::get, routing::post, Json, Router};
use serde::Deserialize;
use std::net::SocketAddr;

const NETWORK_BATCH_SIZE: usize = 100;

pub struct Client {
    id: ClientId,
    network: Network,
    client_data: ClientData,
    config: ClientConfig,
    active_server: NodeId,
    final_request_count: Option<usize>,
    next_request_id: usize,
    shim_rx: mpsc::Receiver<ShimCommand>,
    shutdown: bool,
    pending_writes: HashMap<CommandId, oneshot::Sender<()>>,
    pending_reads: HashMap<CommandId, oneshot::Sender<Option<String>>>,
    end_ack: Option<oneshot::Sender<()>>,
}

#[derive(Debug)]
pub enum ShimCommand {
    Put {
        key: String,
        value: String,
        resp: oneshot::Sender<Result<(), String>>,
    },
    Get {
        key: String,
        resp: oneshot::Sender<Result<Option<String>, String>>,
    },
    End {
        resp: oneshot::Sender<()>,
    },
}

#[derive(Clone)]
struct ShimState {
    tx: mpsc::Sender<ShimCommand>,
}

#[derive(Deserialize)]
struct PutRequest {
    key: String,
    value: String,
}

#[derive(Deserialize)]
struct GetRequest {
    key: String,
}

async fn run_http_shim(addr: String, tx: mpsc::Sender<ShimCommand>) {
    let state = ShimState { tx };

    let app = Router::new()
        .route("/put", post(put_handler))
        .route("/get", post(get_handler))
        .route("/end", get(end_handler))
        .with_state(state);

    let socket_addr: SocketAddr = addr.parse().expect("Invalid shim address");
    let listener = tokio::net::TcpListener::bind(socket_addr)
        .await
        .expect("Failed to bind shim address");

    info!("Starting client HTTP shim on {}", socket_addr);

    if let Err(e) = axum::serve(listener, app).await {
        error!("HTTP shim server error: {}", e);
    }
}

async fn put_handler(
    State(state): State<ShimState>,
    Json(payload): Json<PutRequest>,
) -> Json<serde_json::Value> {
    let (resp_tx, resp_rx) = oneshot::channel();
    if let Err(e) = state
        .tx
        .send(ShimCommand::Put {
            key: payload.key,
            value: payload.value,
            resp: resp_tx,
        })
        .await
    {
        error!("Failed to send PUT command to client: {}", e);
        return Json(serde_json::json!({ "status": "error", "reason": "client channel closed" }));
    }

    match tokio::time::timeout(Duration::from_secs(5), resp_rx).await {
        Ok(Ok(Ok(()))) => Json(serde_json::json!({ "status": "ok" })),
        Ok(Ok(Err(reason))) => Json(serde_json::json!({ "status": "error", "reason": reason })),
        Ok(Err(_)) => Json(serde_json::json!({ "status": "error", "reason": "client dropped response" })),
        Err(_) => Json(serde_json::json!({ "status": "timeout" })),
    }
}

async fn get_handler(
    State(state): State<ShimState>,
    Json(payload): Json<GetRequest>,
) -> Json<serde_json::Value> {
    let (resp_tx, resp_rx) = oneshot::channel();
    if let Err(e) = state
        .tx
        .send(ShimCommand::Get {
            key: payload.key,
            resp: resp_tx,
        })
        .await
    {
        error!("Failed to send GET command to client: {}", e);
        return Json(serde_json::json!({ "status": "error", "reason": "client channel closed" }));
    }

    match tokio::time::timeout(Duration::from_secs(5), resp_rx).await {
        Ok(Ok(Ok(value))) => Json(serde_json::json!({ "status": "ok", "value": value })),
        Ok(Ok(Err(reason))) => Json(serde_json::json!({ "status": "error", "reason": reason })),
        Ok(Err(_)) => Json(serde_json::json!({ "status": "error", "reason": "client dropped response" })),
        Err(_) => Json(serde_json::json!({ "status": "timeout" })),
    }
}

async fn end_handler(State(state): State<ShimState>) -> Json<serde_json::Value> {
    let (resp_tx, resp_rx) = oneshot::channel();
    if let Err(e) = state.tx.send(ShimCommand::End { resp: resp_tx }).await {
        error!("Failed to send END command to client: {}", e);
        return Json(serde_json::json!({ "status": "error", "reason": "client channel closed" }));
    }

    match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
        Ok(Ok(())) => Json(serde_json::json!({ "status": "ended" })),
        Ok(Err(_)) => Json(serde_json::json!({ "status": "error", "reason": "client dropped end ack" })),
        Err(_) => Json(serde_json::json!({ "status": "timeout" })),
    }
}

impl Client {
    pub async fn new(config: ClientConfig) -> Self {
        let (shim_tx, shim_rx) = mpsc::channel(100);

        // Start the HTTP shim in the background using the port
        // configured for this client (e.g., 127.0.0.1:8011 or 127.0.0.1:8012).
        let shim_addr = config.shim_address.clone();
        tokio::spawn(run_http_shim(shim_addr, shim_tx));

        let network = Network::new(
            vec![(config.server_id, config.server_address.clone())],
            NETWORK_BATCH_SIZE,
        )
        .await;
        Client {
            id: config.server_id,
            network,
            client_data: ClientData::new(),
            active_server: config.server_id,
            config,
            final_request_count: None,
            next_request_id: 0,
            shim_rx,
            shutdown: false,
            pending_writes: HashMap::new(),
            pending_reads: HashMap::new(),
            end_ack: None,
        }
    }

    pub async fn run(&mut self) {
        // Wait for server to signal start
        info!("{}: Waiting for start signal from server", self.id);
        match self.network.server_messages.recv().await {
            Some(ServerMessage::StartSignal(start_time)) => {
                Self::wait_until_sync_time(&mut self.config, start_time).await;
            }
            _ => panic!("Error waiting for start signal"),
        }

        // Main event loop
        info!("{}: Starting event loop (shim + server messages)", self.id);
        loop {
            tokio::select! {
                biased;
                Some(msg) = self.network.server_messages.recv() => {
                    self.handle_server_message(msg);
                }
                Some(cmd) = self.shim_rx.recv() => {
                    self.handle_shim_command(cmd).await;
                }
                else => {
                    break;
                }
            }

            if self.shutdown {
                info!("{}: Shutdown requested, leaving event loop", self.id);
                break;
            }
        }

        info!(
            "{}: Client finished: collected {} responses",
            self.id,
            self.client_data.response_count(),
        );
        self.network.shutdown();
        self.save_results().expect("Failed to save results");
        if let Some(tx) = self.end_ack.take() {
            let _ = tx.send(());
        }
    }

    fn handle_server_message(&mut self, msg: ServerMessage) {
        debug!("Recieved {msg:?}");
        match msg {
            ServerMessage::StartSignal(_) => (),
            ServerMessage::Write(cmd_id) => {
                self.client_data.new_response(cmd_id);
                if let Some(tx) = self.pending_writes.remove(&cmd_id) {
                    let _ = tx.send(());
                }
            }
            ServerMessage::Read(cmd_id, value) => {
                self.client_data.new_response(cmd_id);
                if let Some(tx) = self.pending_reads.remove(&cmd_id) {
                    let _ = tx.send(value);
                }
            }
        }
    }

    async fn send_request(&mut self, cmd: KVCommand, is_write: bool) {
        let request = ClientMessage::Append(self.next_request_id, cmd);
        debug!("Sending {request:?}");
        self.network.send(self.active_server, request).await;
        self.client_data.new_request(is_write);
        self.next_request_id += 1;
    }

    fn run_finished(&self) -> bool {
        if let Some(count) = self.final_request_count {
            if self.client_data.request_count() >= count {
                return true;
            }
        }
        return false;
    }

    async fn handle_shim_command(&mut self, cmd: ShimCommand) {
        match cmd {
            ShimCommand::Put { key, value, resp } => {
                let cmd_id = self.next_request_id;
                let kv_cmd = KVCommand::Put(key, value);
                self.pending_writes.insert(cmd_id, {
                    // Translate completion into HTTP response
                    let (tx, rx) = oneshot::channel::<()>();
                    tokio::spawn(async move {
                        let res = match rx.await {
                            Ok(()) => Ok(()),
                            Err(_) => Err("write response channel closed".to_string()),
                        };
                        let _ = resp.send(res);
                    });
                    tx
                });
                self.send_request(kv_cmd, true).await;
            }
            ShimCommand::Get { key, resp } => {
                let cmd_id = self.next_request_id;
                let kv_cmd = KVCommand::Get(key);
                self.pending_reads.insert(cmd_id, {
                    let (tx, rx) = oneshot::channel::<Option<String>>();
                    tokio::spawn(async move {
                        let res = match rx.await {
                            Ok(v) => Ok(v),
                            Err(_) => Err("read response channel closed".to_string()),
                        };
                        let _ = resp.send(res);
                    });
                    tx
                });
                self.send_request(kv_cmd, false).await;
            }
            ShimCommand::End { resp } => {
                info!("{}: Received END command from shim", self.id);
                self.end_ack = Some(resp);
                self.shutdown = true;
            }
        }
    }

    // Wait until the scheduled start time to synchronize client starts.
    // If start time has already passed, start immediately.
    async fn wait_until_sync_time(config: &mut ClientConfig, scheduled_start_utc_ms: i64) {
        // // Desync the clients a bit
        // let mut rng = rand::thread_rng();
        // let scheduled_start_utc_ms = scheduled_start_utc_ms + rng.gen_range(1..100);
        let now = Utc::now();
        let milliseconds_until_sync = scheduled_start_utc_ms - now.timestamp_millis();
        config.sync_time = Some(milliseconds_until_sync);
        if milliseconds_until_sync > 0 {
            tokio::time::sleep(Duration::from_millis(milliseconds_until_sync as u64)).await;
        } else {
            warn!("Started after synchronization point!");
        }
    }

    fn save_results(&self) -> Result<(), std::io::Error> {
        self.client_data.save_summary(self.config.clone())?;
        self.client_data
            .to_csv(self.config.output_filepath.clone())?;
        Ok(())
    }
}
