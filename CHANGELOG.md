# Changelog

## 0.2.0

### Breaking changes
- Added `will`, `username`, `password`, and `properties` fields to `Connect` (and new `LastWill` struct).
- Added `properties: ConnAckProperties` (`#[non_exhaustive]`) to `ConnAck` with `ConnAck::new` and builder helpers.
- Changed `MqttPacket::Disconnect` from a unit variant to `MqttPacket::Disconnect(Disconnect)` (supporting v5 reason codes).
- Added `reason_codes: Vec<u8>` to `UnsubAck`.
- Removed unused `tracing` dependency and unused `serde` / `serde-support` feature.

### Fixed
- **MQTT v5.0 `CONNACK` wire compliance**: include the mandatory Property Length varint (minimum remaining length `3`) and encode `ConnAckProperties`.
- **Zero-panic decoding**: replaced all unchecked `get_*` / `copy_to_slice` / `advance` calls with bounds-checked helpers in `utils.rs`, strictly validating UTF-8 strings (rejecting `U+0000`), fixed-header flags, QoS 3, and property sub-slice bounds.
- **Variable integer safety**: fixed `u32` overflow on 5-byte varints in `read_var_int`, rejected non-minimal encodings, and enforced the `268_435_455` limit in `write_var_int`.
- **MQTT v5.0 packet framing**: safely skip v5 properties in `SUBSCRIBE` / `UNSUBSCRIBE` / `SUBACK` / `UNSUBACK` / `PUBREC` / `PUBREL` / `PUBCOMP` / `DISCONNECT`, and encode v5 `UNSUBACK` + `DISCONNECT` reason codes.
- **Stream safety on `PayloadTooLarge`**: mark `MqttCodec` as poisoned if a partial oversized packet cannot be drained cleanly.
- **Integration tests**: fixed `tests/integration_test.rs` to await the mock broker task and assert `rumqttc` incoming events/reason codes instead of silently passing on failure.

### Added
- Exhaustive truncation regression tests and deterministic fuzz/property decoder suite (`tests/fuzz_decode.rs`).
- Reference `examples/echo_gateway.rs` and `scripts/interop_paho.py` for live `mosquitto_pub` + `paho-mqtt` CI interoperability verification.
- `AGENTS.md` and updated `README.md` documenting scope and Danube alignment.

## 0.1.5

- Initial release with MQTT v3.1.1 / v5.0 framing, `max_packet_size` limit, and `PubAck` v5 reason codes.
