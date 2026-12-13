# Examples

## `echo_gateway.rs`

`echo_gateway` is a minimal MQTT v3.1.1 and v5.0 TCP ingest gateway built directly on `mqtt_frame::MqttCodec`. It accepts connections, advertises v5 `ConnAckProperties` (`MaximumQoS = 1`, `RetainAvailable = false`, `MaximumPacketSize`, `TopicAliasMaximum = 64`), logs received publishes, rejects `SUBSCRIBE` with `0x80` (ingest-only behavior), replies `UNSUBACK`, and handles `PINGREQ` / `DISCONNECT`.

Because it is a server, running it by itself prints `LISTENING 127.0.0.1:18830` and waits for an MQTT client to connect.

### 1. Start the gateway (Terminal 1)

Without authentication:

```bash
cargo run --example echo_gateway
```

With static username/password enforcement:

```bash
MQTT_REQUIRE_USER=danube MQTT_REQUIRE_PASS=secret cargo run --example echo_gateway
```

### 2. Send test traffic (Terminal 2)

#### Option A: `mosquitto_pub` (local binary or Docker)

MQTT v5.0 publish with v5 user property and Last Will:

```bash
mosquitto_pub -h 127.0.0.1 -p 18830 -V 5 -q 1 \
  -u danube -P secret \
  --will-topic "devices/dev-1/lwt" --will-payload "offline" --will-qos 1 \
  -D publish user-property site plant-7 \
  -t "sensors/dev-1/temp" -m '{"temp":22.5}'
```

Or with Docker if `mosquitto_pub` is not installed locally:

```bash
docker run --rm --network host eclipse-mosquitto:2 \
  mosquitto_pub -h 127.0.0.1 -p 18830 -V 5 -q 1 \
  -t "sensors/dev-1/temp" -m '{"temp":22.5}'
```

MQTT v3.1.1 publish:

```bash
mosquitto_pub -h 127.0.0.1 -p 18830 -V 311 -q 1 \
  -t "sensors/dev-1/temp" -m '{"temp":22.5}'
```

Test v5 `PUBACK 0x99` (Payload Format Invalid) on the reject topic (`bad/payload` by default):

```bash
mosquitto_pub -h 127.0.0.1 -p 18830 -V 5 -q 1 -d -t "bad/payload" -m "invalid"
```

#### Option B: Python `paho-mqtt` interop suite

Exercises v3.1.1, v5.0 (`ConnAckProperties`, `PUBACK 0x00`, `PUBACK 0x99`, `SUBACK 0x80`, `UNSUBACK`), and rejected credentials:

```bash
pip install "paho-mqtt>=2.0"
python3 scripts/interop_paho.py
```

### Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `MQTT_LISTEN` | `127.0.0.1:18830` | TCP bind address |
| `MQTT_MAX_PACKET_SIZE` | `262144` | Max decoded packet body size (bytes) |
| `MQTT_REQUIRE_USER` | unset | Required `CONNECT` username (optional) |
| `MQTT_REQUIRE_PASS` | unset | Required `CONNECT` password (optional) |
| `MQTT_REJECT_TOPIC` | `bad/payload` | Topic that triggers v5 `PUBACK 0x99` |

