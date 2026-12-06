use std::pin::Pin;
use std::time::Duration;

use chrono::Utc;
use futures_util::StreamExt;
use kopuzer_proto::v1::remote_control_service_server::RemoteControlService;
use kopuzer_proto::v1::{
    CommandAck, DeviceTunnelFrame, ListOnlineDevicesRequest, ListOnlineDevicesResponse,
    OnlineDevice, RelayedCommand, SendCommandRequest, SendCommandResponse, ServerTunnelFrame,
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

const COMMAND_ACK_TTL: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
struct WireRelayedCommand {
    command_id: String,
    from_device_id: String,
    ciphertext: Vec<u8>,
    nonce: Vec<u8>,
    sent_at_unix_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct WireCommandAck {
    command_id: String,
    ok: bool,
    error: String,
}

/// Kept untagged so rolling deploys stay compatible with bare `WireRelayedCommand` payloads.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum WireRemoteMessage {
    Command(WireRelayedCommand),
    Ack(WireCommandAck),
}

fn command_sender_key(user_id: &str, command_id: &str) -> String {
    format!("kopuzer:remote_cmd:{user_id}:{command_id}")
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
            let connection_id = Uuid::new_v4().to_string();
            let mut presence = OnlineDevicePresence {
                device_id: auth.device_id.clone(),
                name: String::new(),
                platform: String::new(),
                public_key: Vec::new(),
                state_ciphertext: Vec::new(),
                state_nonce: Vec::new(),
                last_heartbeat_unix_ms: Utc::now().timestamp_millis(),
                connection_id: connection_id.clone(),
            };

            // Wait for the initial hello (or fall back to JWT's device_id); if the
            // stream closed immediately, skip registering a ghost device.
            let Some(Ok(first)) = inbound.next().await else {
                return;
            };
            match first.payload {
                Some(device_tunnel_frame::Payload::Hello(hello)) => {
                    let claimed = hello.device_id.trim();
                    if !claimed.is_empty() {
                        if !auth.device_id.is_empty() && claimed != auth.device_id {
                            let _ = tx
                                .send(Err(Status::permission_denied(
                                    "hello device_id does not match authenticated device",
                                )))
                                .await;
                            return;
                        }
                        presence.device_id = claimed.to_string();
                    }
                    presence.name = hello.name;
                    presence.platform = hello.platform;
                    presence.public_key = hello.public_key;
                }
                Some(device_tunnel_frame::Payload::StateUpdate(update)) => {
                    presence.state_ciphertext = update.state_ciphertext;
                    presence.state_nonce = update.state_nonce;
                }
                _ => {}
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
                        .remove_online_device_if_connection(
                            &user_id_str,
                            &device_id,
                            &connection_id,
                        )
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
                    .remove_online_device_if_connection(&user_id_str, &device_id, &connection_id)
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
                                Some(device_tunnel_frame::Payload::CommandAck(ack)) => {
                                    if !ack.ok {
                                        tracing::warn!(
                                            user_id = %user_id_str,
                                            device_id = %device_id,
                                            command_id = %ack.command_id,
                                            error = %ack.error,
                                            "remote command rejected by target device"
                                        );
                                    }
                                    let sender_key = command_sender_key(&user_id_str, &ack.command_id);
                                    if let Ok(Some(from_device_id)) = state.redis.take_ephemeral(&sender_key).await
                                        && let Ok(payload) = serde_json::to_string(&WireRemoteMessage::Ack(WireCommandAck {
                                            command_id: ack.command_id,
                                            ok: ack.ok,
                                            error: ack.error,
                                        }))
                                    {
                                        let reply_channel = remote_device_channel(&user_id_str, &from_device_id);
                                        let _ = state.redis.publish(&reply_channel, &payload).await;
                                    }
                                }
                                None => {}
                            },
                            Some(Err(_)) | None => break,
                        }
                    }
                    msg = pubsub_stream.next() => {
                        let Some(msg) = msg else { break };
                        let Ok(raw) = msg.get_payload::<String>() else { continue };
                        let Ok(event) = serde_json::from_str::<WireRemoteMessage>(&raw) else { continue };
                        let frame = match event {
                            WireRemoteMessage::Command(cmd) => ServerTunnelFrame {
                                payload: Some(server_tunnel_frame::Payload::Command(RelayedCommand {
                                    command_id: cmd.command_id,
                                    from_device_id: cmd.from_device_id,
                                    ciphertext: cmd.ciphertext,
                                    nonce: cmd.nonce,
                                    sent_at_unix_ms: cmd.sent_at_unix_ms,
                                })),
                            },
                            WireRemoteMessage::Ack(ack) => ServerTunnelFrame {
                                payload: Some(server_tunnel_frame::Payload::Ack(CommandAck {
                                    command_id: ack.command_id,
                                    ok: ack.ok,
                                    error: ack.error,
                                })),
                            },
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
                .remove_online_device_if_connection(&user_id_str, &device_id, &connection_id)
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
        let user_id_str = auth.user_id.to_string();
        if !from_device_id.is_empty() {
            let sender_key = command_sender_key(&user_id_str, &command_id);
            self.state
                .redis
                .set_ephemeral(&sender_key, &from_device_id, COMMAND_ACK_TTL)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
        }
        let wire = WireRemoteMessage::Command(WireRelayedCommand {
            command_id: command_id.clone(),
            from_device_id,
            ciphertext: req.ciphertext,
            nonce: req.nonce,
            sent_at_unix_ms: Utc::now().timestamp_millis(),
        });
        let payload = serde_json::to_string(&wire).map_err(|e| Status::internal(e.to_string()))?;
        let channel = remote_device_channel(&user_id_str, req.target_device_id.trim());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_remote_message_roundtrips_commands_and_acks() {
        let cmd_json = serde_json::to_string(&WireRemoteMessage::Command(WireRelayedCommand {
            command_id: "c1".into(),
            from_device_id: "d1".into(),
            ciphertext: vec![1, 2, 3],
            nonce: vec![4, 5, 6],
            sent_at_unix_ms: 1234,
        }))
        .expect("serialize command");
        assert!(matches!(
            serde_json::from_str::<WireRemoteMessage>(&cmd_json).expect("deserialize command"),
            WireRemoteMessage::Command(cmd) if cmd.command_id == "c1"
        ));

        let ack_json = serde_json::to_string(&WireRemoteMessage::Ack(WireCommandAck {
            command_id: "c1".into(),
            ok: false,
            error: "decryption failed".into(),
        }))
        .expect("serialize ack");
        assert!(matches!(
            serde_json::from_str::<WireRemoteMessage>(&ack_json).expect("deserialize ack"),
            WireRemoteMessage::Ack(ack) if !ack.ok && ack.error == "decryption failed"
        ));
    }
}
