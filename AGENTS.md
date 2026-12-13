# AGENTS.md: mqtt-frame

Sans-I/O MQTT v3.1.1 and v5.0 codec library powering Danube's MQTT Ingest Gateway (`danube-edge`).

## Entry points

- `src/codec.rs`: `MqttCodec` (`Decoder` + `Encoder` for `MqttPacket`) and `parse_properties`.
- `src/packet.rs`: packet structs (`Connect`, `ConnAck`, `ConnAckProperties`, `LastWill`, `Publish`, `PubAck`, `UnsubAck`, `Disconnect`, `Property`, `ProtocolLevel`).
- `src/utils.rs`: bounds-checked buffer readers (`read_var_int`, `read_u8`, `read_u16`, `read_u32`, `read_mqtt_string`, `read_binary_data`, `skip_bytes`) and writers (`write_var_int`, `write_mqtt_string`).
- `src/error.rs`: `MqttError`.
- `examples/echo_gateway.rs`: minimal TCP gateway example used by CI interop tests (`mosquitto_pub` and `scripts/interop_paho.py`).

## Scope & Relationship to Danube

- This crate exists primarily to serve `danube-edge` (MQTT telemetry ingest → Danube WAL).
- **In scope**: zero-panic decoding of client packets (`CONNECT`, `PUBLISH`, `PUBACK`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PINGREQ`, `DISCONNECT`), zero-copy `Bytes` payload slicing, `max_packet_size` DoS protection, and server response encoding (`CONNACK` with v5 properties, `PUBACK` with reason codes, `SUBACK`, `UNSUBACK`, `PINGRESP`, `DISCONNECT`).
- **Out of scope unless Danube needs it**: outbound `PUBLISH` / client-side `CONNECT` encoding, preserving v5 subscription options (`NoLocal` / `RetainAsPublished` / `RetainHandling`), and QoS 2 reason-code extensions (`PUBREC`/`PUBREL`/`PUBCOMP`).
- Features unused by Danube are acceptable **only if** they keep dependencies minimal (only `bytes`, `tokio-util`, `thiserror`), preserve zero-copy payloads, and do not regress performance, wire compliance, or API ergonomics for `danube-edge`.

## Hard Invariants

1. **Zero panics on untrusted input.** Every byte read in `decode()` and `parse_properties()` must go through bounds-checked `utils::read_*` helpers. Truncated, oversized, or malformed packets must return `Ok(None)` or `Err(MqttError)`.
2. **MQTT §1.5.4 / §1.5.5 compliance.** Strings reject invalid UTF-8 and `U+0000` (`read_mqtt_string`). Variable integers enforce `<= 4` bytes, `<= 268_435_455`, and minimal encoding without integer overflow.
3. **MQTT v5.0 `CONNACK` property length.** When `protocol_level == ProtocolLevel::V5`, `CONNACK` must always include the Property Length varint (even `0x00` when empty). Never emit a 2-byte remaining length for v5 `CONNACK`.
4. **Zero-copy payloads.** `Publish::payload` slices directly out of the frozen frame `Bytes` without copying.
5. **Stream framing safety.** If `max_packet_size` rejects a packet before all its bytes are buffered, `MqttCodec` marks itself `poisoned` and refuses further decoding so callers close the connection instead of desyncing.

## Pitfalls

- `rumqttc` integration tests (`tests/integration_test.rs`) must **always** await the mock broker's `JoinHandle` and assert client-side `Event::Incoming(...)` / `StateError` results. Never spawn the broker detached or swallow `eventloop.poll()` errors (that previously masked a completely broken v5 `CONNACK`).
- `ConnAckProperties` is `#[non_exhaustive]`: add new v5 properties as `Option<T>` fields without breaking downstream crates.

## Verification

```bash
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```
