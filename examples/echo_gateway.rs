//! Minimal MQTT v3.1.1 / v5.0 ingest gateway example built directly on `mqtt_frame::MqttCodec`.
//!
//! Used both as a reference example and as the live server target for CI
//! interoperability tests with `mosquitto_pub` and Python `paho-mqtt`.
//!
//! Environment variables:
//! - `MQTT_LISTEN`: bind address (default `127.0.0.1:18830`)
//! - `MQTT_MAX_PACKET_SIZE`: max frame remaining length in bytes (default `262144`)
//! - `MQTT_REQUIRE_USER` / `MQTT_REQUIRE_PASS`: optional static credentials check
//! - `MQTT_REJECT_TOPIC`: MQTT topic returning v5 `PUBACK 0x99` (default `bad/payload`)

use std::env;

use futures::{SinkExt, StreamExt};
use mqtt_frame::packet::{ConnAck, PubAck, SubAck, UnsubAck};
use mqtt_frame::{ConnAckProperties, Disconnect, MqttCodec, MqttError, MqttPacket, ProtocolLevel};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

#[derive(Clone)]
struct GatewayConfig {
    max_packet_size: usize,
    require_user: Option<String>,
    require_pass: Option<Vec<u8>>,
    reject_topic: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = env::var("MQTT_LISTEN").unwrap_or_else(|_| "127.0.0.1:18830".to_string());
    let max_packet_size = env::var("MQTT_MAX_PACKET_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(262_144);
    let require_user = env::var("MQTT_REQUIRE_USER").ok().filter(|s| !s.is_empty());
    let require_pass = env::var("MQTT_REQUIRE_PASS")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| s.into_bytes());
    let reject_topic = env::var("MQTT_REJECT_TOPIC").unwrap_or_else(|_| "bad/payload".to_string());

    let cfg = GatewayConfig {
        max_packet_size,
        require_user,
        require_pass,
        reject_topic,
    };

    let listener = TcpListener::bind(&addr).await?;
    println!("LISTENING {}", listener.local_addr()?);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("Shutting down echo_gateway");
                break;
            }
            accepted = listener.accept() => {
                let (socket, peer) = accepted?;
                let cfg = cfg.clone();
                tokio::spawn(async move {
                    if let Err(err) = handle_connection(socket, cfg).await {
                        eprintln!("connection {peer} error: {err}");
                    }
                });
            }
        }
    }

    Ok(())
}

async fn handle_connection(
    socket: TcpStream,
    cfg: GatewayConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut framed = Framed::new(socket, MqttCodec::with_max_packet_size(cfg.max_packet_size));

    let connect = match framed.next().await {
        Some(Ok(MqttPacket::Connect(c))) => c,
        Some(Ok(_)) => return Ok(()),
        Some(Err(e)) => return Err(e.into()),
        None => return Ok(()),
    };

    let user_ok = match &cfg.require_user {
        Some(expected) => connect.username.as_deref() == Some(expected.as_str()),
        None => true,
    };
    let pass_ok = match &cfg.require_pass {
        Some(expected) => connect.password.as_deref() == Some(expected.as_slice()),
        None => true,
    };

    if !user_ok || !pass_ok {
        eprintln!(
            "CONNECT rejected client_id={:?} user={:?} ({:?})",
            connect.client_id, connect.username, connect.protocol_level
        );
        let code = match connect.protocol_level {
            ProtocolLevel::V311 => 0x04, // Bad user name or password
            ProtocolLevel::V5 => 0x86,   // Bad User Name or Password
        };
        let props = if connect.protocol_level == ProtocolLevel::V5 {
            ConnAckProperties::new().with_reason_string("invalid credentials")
        } else {
            ConnAckProperties::new()
        };
        framed
            .send(MqttPacket::ConnAck(
                ConnAck::new(false, code).with_properties(props),
            ))
            .await?;
        return Ok(());
    }

    let mut connack = ConnAck::new(false, 0x00);
    if connect.protocol_level == ProtocolLevel::V5 {
        let mut props = ConnAckProperties::new()
            .with_maximum_qos(1)
            .with_retain_available(false)
            .with_maximum_packet_size(cfg.max_packet_size as u32)
            .with_topic_alias_maximum(64);
        if connect.client_id.is_empty() {
            props = props.with_assigned_client_identifier("echo-auto-client");
        }
        connack = connack.with_properties(props);
    }

    framed.send(MqttPacket::ConnAck(connack)).await?;
    println!(
        "CONNECT client_id={:?} ({:?}) will={}",
        connect.client_id,
        connect.protocol_level,
        connect.will.is_some()
    );

    let mut last_will = connect.will;
    let mut clean_disconnect = false;

    while let Some(item) = framed.next().await {
        let packet = match item {
            Ok(p) => p,
            Err(MqttError::PayloadTooLarge { .. }) => {
                if connect.protocol_level == ProtocolLevel::V5 {
                    let _ = framed
                        .send(MqttPacket::Disconnect(Disconnect::with_reason(0x95)))
                        .await;
                }
                break;
            }
            Err(e) => return Err(e.into()),
        };

        match packet {
            MqttPacket::Publish(p) => {
                println!(
                    "PUBLISH topic={:?} qos={} bytes={} props={}",
                    p.topic,
                    p.qos,
                    p.payload.len(),
                    p.properties.len()
                );
                if p.qos == 1 {
                    if let Some(pid) = p.packet_id {
                        let reason_code = if connect.protocol_level == ProtocolLevel::V5 {
                            if p.topic == cfg.reject_topic {
                                Some(0x99) // Payload format invalid
                            } else {
                                Some(0x00)
                            }
                        } else {
                            None
                        };
                        framed
                            .send(MqttPacket::PubAck(PubAck {
                                packet_id: pid,
                                reason_code,
                            }))
                            .await?;
                    }
                }
            }
            MqttPacket::PingReq => {
                framed.send(MqttPacket::PingResp).await?;
            }
            MqttPacket::Subscribe(sub) => {
                let return_codes = vec![0x80; sub.filters.len()];
                framed
                    .send(MqttPacket::SubAck(SubAck {
                        packet_id: sub.packet_id,
                        return_codes,
                    }))
                    .await?;
            }
            MqttPacket::Unsubscribe(unsub) => {
                let reason_codes = vec![0x00; unsub.filters.len()];
                framed
                    .send(MqttPacket::UnsubAck(UnsubAck {
                        packet_id: unsub.packet_id,
                        reason_codes,
                    }))
                    .await?;
            }
            MqttPacket::Disconnect(_) => {
                clean_disconnect = true;
                last_will = None;
                break;
            }
            _ => {}
        }
    }

    if !clean_disconnect {
        if let Some(will) = last_will {
            eprintln!("unclean disconnect; would publish will to {}", will.topic);
        }
    }

    Ok(())
}
