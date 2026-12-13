# mqtt-frame

`mqtt-frame` is a lightweight, zero-copy, Sans-I/O MQTT v3.1.1 and v5.0 protocol codec (`Decoder` / `Encoder`) built on `tokio_util::codec` and `bytes`.

## Scope & Relationship to Danube

`mqtt-frame` is built primarily to power [Danube](https://github.com/danube-messaging/danube)'s **MQTT Ingest Gateway** (`danube-edge`).

Because Danube acts as a telemetry ingestion gateway rather than a general-purpose pub/sub MQTT broker, the crate intentionally prioritizes **server-side ingest**:

* **In scope**:
  * Zero-panic, bounds-checked decoding of untrusted client traffic (MQTT v3.1.1 and v5.0).
  * Zero-copy payload slicing (`BytesMut::split_to().freeze()`).
  * Pre-allocation `max_packet_size` protection.
  * Full `CONNECT` parsing (credentials/JWTs, Last Will & Testament, MQTT v5 properties).
  * `PUBLISH` (QoS 0/1/2 header parsing, v5 properties), `PINGREQ`/`PINGRESP`, `DISCONNECT` (with v5 reason codes).
  * `CONNACK` with MQTT v5 capability advertisement (`ConnAckProperties`: `MaximumQoS`, `RetainAvailable`, `MaximumPacketSize`, `TopicAliasMaximum`, `AssignedClientIdentifier`, `ReasonString`).
  * `PUBACK` (with v5 reason codes such as `0x99` Payload Format Invalid), `SUBACK` (`0x80` rejection), and `UNSUBACK` (with v5 reason codes).
* **Intentionally out of scope right now**:
  * Outbound `PUBLISH` / client-side `CONNECT` & `SUBSCRIBE` encoders (not needed by an ingest gateway).
  * MQTT v5 subscription options (`NoLocal`, `RetainAsPublished`, `RetainHandling`) — `SUBSCRIBE` and `UNSUBSCRIBE` skip v5 properties safely so the gateway can reject subscriptions cleanly without panicking or desynchronizing the stream.
  * MQTT v5 QoS 2 reason codes on `PUBREC` / `PUBREL` / `PUBCOMP`.

You are welcome to fork this crate and build a full MQTT broker or client SDK on top of it. Contributions that add features Danube does not use are also welcome, **provided they stay optional or isolated, keep dependencies minimal, and do not degrade performance or correctness for Danube's ingest path**.

## Usage

```rust
use futures::{SinkExt, StreamExt};
use mqtt_frame::packet::{ConnAck, PubAck};
use mqtt_frame::{ConnAckProperties, MqttCodec, MqttPacket, ProtocolLevel};
use tokio::net::TcpListener;
use tokio_util::codec::Framed;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("0.0.0.0:1883").await?;

    loop {
        let (socket, _) = listener.accept().await?;
        tokio::spawn(async move {
            let mut framed = Framed::new(socket, MqttCodec::with_max_packet_size(262_144));

            while let Some(result) = framed.next().await {
                match result {
                    Ok(MqttPacket::Connect(connect)) => {
                        let mut ack = ConnAck::new(false, 0x00);
                        if connect.protocol_level == ProtocolLevel::V5 {
                            ack = ack.with_properties(
                                ConnAckProperties::new()
                                    .with_maximum_qos(1)
                                    .with_retain_available(false)
                                    .with_maximum_packet_size(262_144),
                            );
                        }
                        if framed.send(MqttPacket::ConnAck(ack)).await.is_err() {
                            break;
                        }
                    }
                    Ok(MqttPacket::Publish(publish)) => {
                        if publish.qos == 1 {
                            if let Some(pid) = publish.packet_id {
                                let _ = framed
                                    .send(MqttPacket::PubAck(PubAck {
                                        packet_id: pid,
                                        reason_code: None,
                                    }))
                                    .await;
                            }
                        }
                    }
                    Ok(MqttPacket::PingReq) => {
                        let _ = framed.send(MqttPacket::PingResp).await;
                    }
                    Ok(MqttPacket::Disconnect(_)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
    }
}
```

## Testing & Interoperability

```bash
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

You can also run the reference ingest gateway example and test against real `mosquitto_pub` or Python `paho-mqtt` clients:

```bash
# Terminal 1
MQTT_REQUIRE_USER=danube MQTT_REQUIRE_PASS=secret cargo run --example echo_gateway

# Terminal 2
python3 scripts/interop_paho.py
mosquitto_pub -h 127.0.0.1 -p 18830 -V 5 -u danube -P secret -q 1 -t "test/t1" -m "hello"
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
