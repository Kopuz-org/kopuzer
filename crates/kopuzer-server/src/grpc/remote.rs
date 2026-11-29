use std::pin::Pin;

use chrono::Utc;
use futures_util::StreamExt;
use kopuzer_proto::v1::remote_control_service_server::RemoteControlService;
use kopuzer_proto::v1::{
    DeviceTunnelFrame, ListOnlineDevicesRequest, ListOnlineDevicesResponse, OnlineDevice,
    RelayedCommand, SendCommandRequest, SendCommandResponse, ServerTunnelFrame,
    device_tunnel_frame, server_tunnel_frame,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::grpc::AppState;
use crate::redis_store::{OnlineDevicePresence, remote_device_channel};

#[derive(Serialize, Deserialize)]
struct WireRelayedCommand {
    command_id: String,
    from_device_id: String,
    ciphertext: Vec<u8>,
    nonce: Vec<u8>,
    sent_at_unix_ms: i64,
}

#[derive(Clone)]
pub struct RemoteGrpc {
    state: AppState,
}

impl RemoteGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl RemoteControlService for RemoteGrpc {
    type ConnectDeviceStream =
        Pin<Box<dyn Stream<Item = Result<ServerTunnelFrame, Status>> + Send>>;

    #[tracing::instrument(skip(self, request))]
    async fn connect_device(
        &self,
        request: Request<Streaming<DeviceTunnelFrame>>,
    ) -> Result<Response<Self::ConnectDeviceStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let mut inbound = request.into_inner();
        let state = self.state.clone();
        let user_id_str = auth.user_id.to_string();

        let (tx, rx) = mpsc::channel::<Result<ServerTunnelFrame, Status>>(64);

        tokio::spawn(async move {
            let mut presence = OnlineDevicePresence {
                device_id: auth.device_id.clone(),
                name: String::new(),
                platform: String::new(),
                public_key: Vec::new(),
                state_ciphertext: Vec::new(),
                state_nonce: Vec::new(),
                last_heartbeat_unix_ms: Utc::now().timestamp_millis(),
            };

            // Wait for the initial hello (or fall back to JWT's device_id).
            if let Some(Ok(first)) = inbound.next().await
                && let Some(device_tunnel_frame::Payload::Hello(hello)) = first.payload
            {
                if !hello.device_id.trim().is_empty() {
                    presence.device_id = hello.device_id.trim().to_string();
                }
                presence.name = hello.name;
                presence.platform = hello.platform;
                presence.public_key = hello.public_key;
            }

            let device_id = presence.device_id.clone();
            let _ = state
                .redis
                .upsert_online_device(&user_id_str, &presence)
                .await;
            state.metrics.active_device_tunnels.inc();

            let mut pubsub = match state.redis.open_pubsub().await {
                Ok(ps) => ps,
                Err(error) => {
                    tracing::error!(%error, "failed to open Redis pubsub for device tunnel");
                    state.metrics.active_device_tunnels.dec();
                    let _ = state
                        .redis
                        .remove_online_device(&user_id_str, &device_id)
                        .await;
                    return;
                }
            };
            let channel = remote_device_channel(&user_id_str, &device_id);
            if let Err(error) = pubsub.subscribe(&channel).await {
                tracing::error!(%error, "failed to subscribe to remote device channel");
                state.metrics.active_device_tunnels.dec();
                let _ = state
                    .redis
                    .remove_online_device(&user_id_str, &device_id)
                    .await;
                return;
            }
            let mut pubsub_stream = pubsub.into_on_message();

            loop {
                tokio::select! {
                    incoming = inbound.next() => {
                        match incoming {
                            Some(Ok(frame)) => match frame.payload {
                                Some(device_tunnel_frame::Payload::Hello(hello)) => {
                                    presence.name = hello.name;
                                    presence.platform = hello.platform;
                                    presence.public_key = hello.public_key;
                                    presence.last_heartbeat_unix_ms = Utc::now().timestamp_millis();
                                    let _ = state.redis.upsert_online_device(&user_id_str, &presence).await;
                                }
                                Some(device_tunnel_frame::Payload::StateUpdate(update)) => {
                                    presence.state_ciphertext = update.state_ciphertext;
                                    presence.state_nonce = update.state_nonce;
                                    presence.last_heartbeat_unix_ms = Utc::now().timestamp_millis();
                                    let _ = state.redis.upsert_online_device(&user_id_str, &presence).await;
                                }
                                Some(device_tunnel_frame::Payload::PingUnixMs(_)) => {
                                    presence.last_heartbeat_unix_ms = Utc::now().timestamp_millis();
                                    let _ = state.redis.upsert_online_device(&user_id_str, &presence).await;
                                    let pong = ServerTunnelFrame {
                                        payload: Some(server_tunnel_frame::Payload::PongUnixMs(
                                            Utc::now().timestamp_millis(),
                                        )),
                                    };
                                    if tx.send(Ok(pong)).await.is_err() {
                                        break;
                                    }
                                }
                                Some(device_tunnel_frame::Payload::CommandAck(_)) | None => {}
                            },
                            Some(Err(_)) | None => break,
                        }
                    }
                    msg = pubsub_stream.next() => {
                        let Some(msg) = msg else { break };
                        let Ok(raw) = msg.get_payload::<String>() else { continue };
                        let Ok(cmd) = serde_json::from_str::<WireRelayedCommand>(&raw) else { continue };
                        let frame = ServerTunnelFrame {
                            payload: Some(server_tunnel_frame::Payload::Command(RelayedCommand {
                                command_id: cmd.command_id,
                                from_device_id: cmd.from_device_id,
                                ciphertext: cmd.ciphertext,
                                nonce: cmd.nonce,
                                sent_at_unix_ms: cmd.sent_at_unix_ms,
                            })),
                        };
                        if tx.send(Ok(frame)).await.is_err() {
                            break;
                        }
                    }
                }
            }

            state.metrics.active_device_tunnels.dec();
            let _ = state
                .redis
                .remove_online_device(&user_id_str, &device_id)
                .await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn list_online_devices(
        &self,
        request: Request<ListOnlineDevicesRequest>,
    ) -> Result<Response<ListOnlineDevicesResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let list = self
            .state
            .redis
            .list_online_devices(&auth.user_id.to_string())
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(ListOnlineDevicesResponse {
            devices: list
                .into_iter()
                .map(|d| OnlineDevice {
                    device_id: d.device_id,
                    name: d.name,
                    platform: d.platform,
                    public_key: d.public_key,
                    state_ciphertext: d.state_ciphertext,
                    state_nonce: d.state_nonce,
                    last_heartbeat_unix_ms: d.last_heartbeat_unix_ms,
                })
                .collect(),
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn send_command(
        &self,
        request: Request<SendCommandRequest>,
    ) -> Result<Response<SendCommandResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        if req.target_device_id.trim().is_empty() {
            return Err(Status::invalid_argument("target_device_id is required"));
        }

        let command_id = Uuid::new_v4().to_string();
        let from_device_id = if req.from_device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.from_device_id.trim().to_string()
        };
        let wire = WireRelayedCommand {
            command_id: command_id.clone(),
            from_device_id,
            ciphertext: req.ciphertext,
            nonce: req.nonce,
            sent_at_unix_ms: Utc::now().timestamp_millis(),
        };
        let payload = serde_json::to_string(&wire).map_err(|e| Status::internal(e.to_string()))?;
        let channel = remote_device_channel(&auth.user_id.to_string(), req.target_device_id.trim());
        let subscribers = self
            .state
            .redis
            .publish(&channel, &payload)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(SendCommandResponse {
            command_id,
            delivered: subscribers > 0,
        }))
    }
}
