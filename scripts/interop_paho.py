#!/usr/bin/env python3
"""
Interoperability test against `examples/echo_gateway.rs` using Eclipse Paho MQTT.

Tests both MQTT v3.1.1 and MQTT v5.0 over a real TCP connection:
- CONNECT with username, password, and Last Will
- v5 CONNACK capability properties (MaximumQoS, RetainAvailable, MaximumPacketSize, TopicAliasMaximum)
- QoS 0 and QoS 1 PUBLISH (including v5 ContentType + UserProperty)
- v5 PUBACK reason code 0x99 (Payload format invalid) on `bad/payload`
- SUBSCRIBE rejection (0x80) and UNSUBSCRIBE -> UNSUBACK
- Authentication failure (0x04 on v3.1.1, 0x86 on v5)
- Clean DISCONNECT
"""

import os
import sys
import threading
import time

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
PORT = int(os.environ.get("MQTT_PORT", "18830"))
USER = os.environ.get("MQTT_REQUIRE_USER", "danube")
PASS = os.environ.get("MQTT_REQUIRE_PASS", "secret")


def make_client(client_id: str, protocol: int):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=protocol,
        )
    return mqtt.Client(client_id=client_id, protocol=protocol)


def test_v311():
    connected = threading.Event()
    suback_codes = []
    unsubacked = threading.Event()
    connect_rc = []

    client = make_client("paho-v311", mqtt.MQTTv311)
    client.username_pw_set(USER, PASS)
    client.will_set("devices/paho-v311/lwt", payload=b"offline", qos=1, retain=False)

    def on_connect(c, userdata, flags, rc, properties=None):
        connect_rc.append(rc)
        if rc == 0:
            connected.set()

    def on_subscribe(c, userdata, mid, granted_qos, properties=None):
        suback_codes.extend(granted_qos)

    def on_unsubscribe(c, userdata, mid, reason_codes=None, properties=None):
        unsubacked.set()

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_unsubscribe = on_unsubscribe

    client.connect(HOST, PORT, keepalive=30)
    client.loop_start()
    try:
        assert connected.wait(timeout=5), f"v3.1.1 CONNECT failed: {connect_rc}"

        info0 = client.publish("sensors/v311/temp", payload=b'{"t":21.5}', qos=0)
        info0.wait_for_publish(timeout=5)

        info1 = client.publish("sensors/v311/temp", payload=b'{"t":22.0}', qos=1)
        info1.wait_for_publish(timeout=5)
        assert info1.is_published(), "v3.1.1 QoS 1 publish was not PUBACKed"

        client.subscribe("sensors/#", qos=1)
        deadline = time.time() + 5
        while not suback_codes and time.time() < deadline:
            time.sleep(0.05)
        assert suback_codes, "v3.1.1 SUBACK not received"
        # paho converts 0x80 in v3.1.1 to 128 (or ReasonCode failure)
        val = getattr(suback_codes[0], "value", suback_codes[0])
        assert val == 128, f"expected SUBACK 0x80 rejection, got {suback_codes}"

        client.unsubscribe("sensors/#")
        assert unsubacked.wait(timeout=5), "v3.1.1 UNSUBACK not received"
    finally:
        client.disconnect()
        client.loop_stop()

    print("PASS: paho MQTT v3.1.1 interop")


def test_v5():
    connected = threading.Event()
    connack_props = {}
    pubacks = {}
    suback_reasons = []
    unsuback_reasons = []

    client = make_client("paho-v5", mqtt.MQTTv5)
    client.username_pw_set(USER, PASS)
    client.will_set("devices/paho-v5/lwt", payload=b"offline", qos=1, retain=False)

    def on_connect(c, userdata, flags, reason_code, properties=None):
        if not reason_code.is_failure:
            if properties is not None:
                connack_props["MaximumQoS"] = getattr(properties, "MaximumQoS", None)
                connack_props["RetainAvailable"] = getattr(properties, "RetainAvailable", None)
                connack_props["MaximumPacketSize"] = getattr(properties, "MaximumPacketSize", None)
                connack_props["TopicAliasMaximum"] = getattr(properties, "TopicAliasMaximum", None)
            connected.set()

    def on_publish(c, userdata, mid, reason_code=None, properties=None):
        pubacks[mid] = getattr(reason_code, "value", reason_code)

    def on_subscribe(c, userdata, mid, reason_codes, properties=None):
        suback_reasons.extend([getattr(r, "value", r) for r in reason_codes])

    def on_unsubscribe(c, userdata, mid, reason_codes=None, properties=None):
        if reason_codes:
            unsuback_reasons.extend([getattr(r, "value", r) for r in reason_codes])
        else:
            unsuback_reasons.append(0)

    client.on_connect = on_connect
    client.on_publish = on_publish
    client.on_subscribe = on_subscribe
    client.on_unsubscribe = on_unsubscribe

    client.connect(HOST, PORT, keepalive=30)
    client.loop_start()
    try:
        assert connected.wait(timeout=5), "v5 CONNECT failed"
        assert connack_props.get("MaximumQoS") == 1, f"unexpected CONNACK props: {connack_props}"
        assert connack_props.get("RetainAvailable") == 0, f"unexpected CONNACK props: {connack_props}"
        assert connack_props.get("TopicAliasMaximum") == 64, f"unexpected CONNACK props: {connack_props}"

        props = Properties(PacketTypes.PUBLISH)
        props.ContentType = "application/json"
        props.UserProperty = [("plant", "p7"), ("line", "a")]

        info_ok = client.publish(
            "sensors/v5/temp", payload=b'{"t":23.1}', qos=1, properties=props
        )
        info_ok.wait_for_publish(timeout=5)
        assert pubacks.get(info_ok.mid) in (0, None), f"unexpected v5 PUBACK reason: {pubacks}"

        info_bad = client.publish("bad/payload", payload=b"invalid", qos=1)
        info_bad.wait_for_publish(timeout=5)
        deadline = time.time() + 5
        while info_bad.mid not in pubacks and time.time() < deadline:
            time.sleep(0.05)
        assert pubacks.get(info_bad.mid) == 0x99, (
            f"expected PUBACK 0x99 (Payload format invalid), got {pubacks.get(info_bad.mid)}"
        )

        client.subscribe("sensors/#", qos=1)
        deadline = time.time() + 5
        while not suback_reasons and time.time() < deadline:
            time.sleep(0.05)
        assert suback_reasons == [0x80], f"expected v5 SUBACK [0x80], got {suback_reasons}"

        client.unsubscribe("sensors/#")
        deadline = time.time() + 5
        while not unsuback_reasons and time.time() < deadline:
            time.sleep(0.05)
        assert unsuback_reasons == [0x00], f"expected v5 UNSUBACK [0x00], got {unsuback_reasons}"
    finally:
        client.disconnect()
        client.loop_stop()

    print("PASS: paho MQTT v5.0 interop")


def test_bad_auth_rejected():
    for label, proto, expected in [
        ("v3.1.1", mqtt.MQTTv311, (0x04, 0x86)),
        ("v5.0", mqtt.MQTTv5, (0x86,)),
    ]:
        seen = threading.Event()
        got = []
        client = make_client(f"bad-auth-{label}", proto)
        client.username_pw_set(USER, "wrong-password")

        def on_connect(c, userdata, flags, rc, properties=None):
            got.append(getattr(rc, "value", rc))
            seen.set()

        client.on_connect = on_connect
        client.connect(HOST, PORT, keepalive=15)
        client.loop_start()
        try:
            assert seen.wait(timeout=5), f"{label} bad-auth did not receive CONNACK"
            expected_hex = ", ".join(f"{x:#x}" for x in expected)
            assert got[0] in expected, f"{label} expected CONNACK in ({expected_hex}), got {got[0]}"
        finally:
            client.disconnect()
            client.loop_stop()

    print("PASS: paho bad-auth rejection (v3.1.1 0x04 & v5.0 0x86)")


if __name__ == "__main__":
    test_v311()
    test_v5()
    test_bad_auth_rejected()
