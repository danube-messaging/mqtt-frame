use std::time::Duration;

use futures::{SinkExt, StreamExt};
use mqtt_frame::packet::{ConnAck, PubAck, SubAck, UnsubAck};
use mqtt_frame::{ConnAckProperties, MqttCodec, MqttPacket, Property, ProtocolLevel};
use rumqttc::{AsyncClient, Event, Incoming, LastWill, MqttOptions, Packet, QoS};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::codec::Framed;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

async fn spawn_mock_broker<F, Fut>(handler: F) -> (u16, JoinHandle<()>)
where
    F: FnOnce(Framed<tokio::net::TcpStream, MqttCodec>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let handle = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let framed = Framed::new(socket, MqttCodec::new());
        handler(framed).await;
    });

    (port, handle)
}

#[tokio::test]
async fn test_rumqttc_v311_connect_auth_will_publish_puback_disconnect() {
    let (port, broker_handle) = spawn_mock_broker(|mut framed| async move {
        // 1. Expect CONNECT with username, password, and Last Will
        match framed.next().await.unwrap().unwrap() {
            MqttPacket::Connect(c) => {
                assert_eq!(c.protocol_level, ProtocolLevel::V311);
                assert_eq!(c.client_id, "v311-client");
                assert!(c.clean_session);
                assert_eq!(c.username.as_deref(), Some("device-user"));
                assert_eq!(c.password.as_deref(), Some(&b"secret-pass"[..]));
                let will = c.will.expect("expected Last Will");
                assert_eq!(will.topic, "devices/v311/status");
                assert_eq!(will.payload.as_ref(), b"offline");
                assert_eq!(will.qos, 1);
                assert!(will.retain);
            }
            other => panic!("Expected CONNECT, got {:?}", other),
        }

        // 2. Send CONNACK
        framed
            .send(MqttPacket::ConnAck(ConnAck::new(false, 0x00)))
            .await
            .unwrap();

        // 3. Expect PUBLISH QoS 1
        let pid = match framed.next().await.unwrap().unwrap() {
            MqttPacket::Publish(p) => {
                assert_eq!(p.topic, "test/v311");
                assert_eq!(p.qos, 1);
                assert_eq!(p.payload.as_ref(), b"hello v311");
                p.packet_id.expect("QoS 1 requires packet_id")
            }
            other => panic!("Expected PUBLISH, got {:?}", other),
        };

        // 4. Send PUBACK
        framed
            .send(MqttPacket::PubAck(PubAck {
                packet_id: pid,
                reason_code: None,
            }))
            .await
            .unwrap();

        // 5. Expect DISCONNECT
        match framed.next().await.unwrap().unwrap() {
            MqttPacket::Disconnect(_) => {}
            other => panic!("Expected DISCONNECT, got {:?}", other),
        }
    })
    .await;

    let mut opts = MqttOptions::new("v311-client", "127.0.0.1", port);
    opts.set_keep_alive(Duration::from_secs(30));
    opts.set_credentials("device-user", "secret-pass");
    opts.set_last_will(LastWill::new(
        "devices/v311/status",
        b"offline".to_vec(),
        QoS::AtLeastOnce,
        true,
    ));

    let (client, mut eventloop) = AsyncClient::new(opts, 10);

    client
        .publish("test/v311", QoS::AtLeastOnce, false, b"hello v311".to_vec())
        .await
        .unwrap();

    let mut saw_connack = false;
    let mut saw_puback = false;
    timeout(TEST_TIMEOUT, async {
        while !saw_puback {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => saw_connack = true,
                Ok(Event::Incoming(Packet::PubAck(_))) => saw_puback = true,
                Ok(_) => {}
                Err(e) => panic!("v3.1.1 eventloop error: {:?}", e),
            }
        }
    })
    .await
    .expect("v3.1.1 client timed out waiting for PUBACK");

    assert!(saw_connack);
    assert!(saw_puback);

    client.disconnect().await.unwrap();
    // Drive eventloop until DISCONNECT flushes out
    let _ = timeout(TEST_TIMEOUT, async {
        while let Ok(ev) = eventloop.poll().await {
            if matches!(ev, Event::Outgoing(rumqttc::Outgoing::Disconnect)) {
                break;
            }
        }
    })
    .await;

    timeout(TEST_TIMEOUT, broker_handle)
        .await
        .expect("broker task timed out")
        .expect("broker task panicked");
}

#[tokio::test]
async fn test_rumqttc_v5_connect_connack_properties_publish_and_puback() {
    use rumqttc::v5::mqttbytes::v5::{
        LastWill as LastWillV5, Packet as PacketV5, PubAckReason, PublishProperties as PubPropsV5,
    };
    use rumqttc::v5::mqttbytes::QoS as QoSV5;
    use rumqttc::v5::{
        AsyncClient as AsyncClientV5, ConnectionError as ConnErrV5, Event as EventV5,
        MqttOptions as MqttOptionsV5, StateError as StateErrV5,
    };

    let (port, broker_handle) = spawn_mock_broker(|mut framed| async move {
        // 1. Expect v5 CONNECT with credentials + Will
        match framed.next().await.unwrap().unwrap() {
            MqttPacket::Connect(c) => {
                assert_eq!(c.protocol_level, ProtocolLevel::V5);
                assert_eq!(c.client_id, "v5-client");
                assert_eq!(c.username.as_deref(), Some("jwt-user"));
                assert_eq!(c.password.as_deref(), Some(&b"eyJ.payload.sig"[..]));
                let will = c.will.expect("expected v5 Last Will");
                assert_eq!(will.topic, "devices/v5/lwt");
                assert_eq!(will.payload.as_ref(), b"gone");
            }
            other => panic!("Expected v5 CONNECT, got {:?}", other),
        }

        // 2. Send v5 CONNACK with capability properties
        let connack_props = ConnAckProperties::new()
            .with_maximum_qos(1)
            .with_retain_available(false)
            .with_maximum_packet_size(262_144)
            .with_topic_alias_maximum(64);
        framed
            .send(MqttPacket::ConnAck(
                ConnAck::new(false, 0x00).with_properties(connack_props),
            ))
            .await
            .unwrap();

        // 3. Expect v5 PUBLISH with properties
        let pid = match framed.next().await.unwrap().unwrap() {
            MqttPacket::Publish(p) => {
                assert_eq!(p.topic, "test/v5");
                assert_eq!(p.qos, 1);
                assert_eq!(p.payload.as_ref(), b"hello v5");
                assert!(p
                    .properties
                    .contains(&Property::ContentType("application/json".into())));
                assert!(p
                    .properties
                    .contains(&Property::UserProperty("sensor".into(), "temp".into())));
                p.packet_id.unwrap()
            }
            other => panic!("Expected v5 PUBLISH, got {:?}", other),
        };

        // 4. Send v5 PUBACK (success short form)
        framed
            .send(MqttPacket::PubAck(PubAck {
                packet_id: pid,
                reason_code: Some(0x00),
            }))
            .await
            .unwrap();

        // 5. Expect second v5 PUBLISH and reject with 0x99 Payload Format Invalid
        let pid2 = match framed.next().await.unwrap().unwrap() {
            MqttPacket::Publish(p) => p.packet_id.unwrap(),
            other => panic!("Expected second PUBLISH, got {:?}", other),
        };

        framed
            .send(MqttPacket::PubAck(PubAck {
                packet_id: pid2,
                reason_code: Some(0x99),
            }))
            .await
            .unwrap();
    })
    .await;

    let mut opts = MqttOptionsV5::new("v5-client", "127.0.0.1", port);
    opts.set_keep_alive(Duration::from_secs(30));
    opts.set_credentials("jwt-user", "eyJ.payload.sig");
    opts.set_last_will(LastWillV5::new(
        "devices/v5/lwt",
        b"gone".to_vec(),
        QoSV5::AtLeastOnce,
        false,
        None,
    ));

    let (client, mut eventloop) = AsyncClientV5::new(opts, 10);

    let pub_props = PubPropsV5 {
        content_type: Some("application/json".into()),
        user_properties: vec![("sensor".into(), "temp".into())],
        ..Default::default()
    };

    client
        .publish_with_properties(
            "test/v5",
            QoSV5::AtLeastOnce,
            false,
            b"hello v5".to_vec(),
            pub_props,
        )
        .await
        .unwrap();

    client
        .publish("test/v5/bad", QoSV5::AtLeastOnce, false, b"bad".to_vec())
        .await
        .unwrap();

    let mut connack_verified = false;
    let mut puback_reasons = Vec::new();

    timeout(TEST_TIMEOUT, async {
        while puback_reasons.len() < 2 {
            match eventloop.poll().await {
                Ok(EventV5::Incoming(PacketV5::ConnAck(ack))) => {
                    let props = ack.properties.expect("expected v5 ConnAckProperties");
                    assert_eq!(props.max_qos, Some(1));
                    assert_eq!(props.retain_available, Some(0));
                    assert_eq!(props.max_packet_size, Some(262_144));
                    assert_eq!(props.topic_alias_max, Some(64));
                    connack_verified = true;
                }
                Ok(EventV5::Incoming(PacketV5::PubAck(ack))) => {
                    puback_reasons.push(ack.reason);
                }
                Err(ConnErrV5::MqttState(StateErrV5::PubAckFail { reason })) => {
                    puback_reasons.push(reason);
                }
                Ok(_) => {}
                Err(e) => panic!("v5 eventloop error: {:?}", e),
            }
        }
    })
    .await
    .expect("v5 client timed out");

    assert!(connack_verified);
    assert_eq!(
        puback_reasons,
        vec![PubAckReason::Success, PubAckReason::PayloadFormatInvalid]
    );

    timeout(TEST_TIMEOUT, broker_handle)
        .await
        .expect("broker task timed out")
        .expect("broker task panicked");
}

#[tokio::test]
async fn test_rumqttc_v5_subscribe_rejected() {
    use rumqttc::v5::mqttbytes::v5::SubscribeReasonCode;
    use rumqttc::v5::mqttbytes::QoS as QoSV5;
    use rumqttc::v5::{
        AsyncClient as AsyncClientV5, ConnectionError as ConnErrV5, MqttOptions as MqttOptionsV5,
        StateError as StateErrV5,
    };

    let (port, broker_handle) = spawn_mock_broker(|mut framed| async move {
        assert!(matches!(
            framed.next().await.unwrap().unwrap(),
            MqttPacket::Connect(_)
        ));
        framed
            .send(MqttPacket::ConnAck(ConnAck::new(false, 0x00)))
            .await
            .unwrap();

        let sub = match framed.next().await.unwrap().unwrap() {
            MqttPacket::Subscribe(s) => s,
            other => panic!("Expected SUBSCRIBE, got {:?}", other),
        };
        assert_eq!(sub.filters.len(), 1);
        assert_eq!(sub.filters[0].0, "sensors/#");
        framed
            .send(MqttPacket::SubAck(SubAck {
                packet_id: sub.packet_id,
                return_codes: vec![0x80],
            }))
            .await
            .unwrap();
    })
    .await;

    let mut opts = MqttOptionsV5::new("v5-sub-test", "127.0.0.1", port);
    opts.set_keep_alive(Duration::from_secs(30));
    let (client, mut eventloop) = AsyncClientV5::new(opts, 10);

    client
        .subscribe("sensors/#", QoSV5::AtLeastOnce)
        .await
        .unwrap();

    let mut saw_suback_rejection = false;
    timeout(TEST_TIMEOUT, async {
        while !saw_suback_rejection {
            match eventloop.poll().await {
                Err(ConnErrV5::MqttState(StateErrV5::SubFail {
                    reason: SubscribeReasonCode::Unspecified,
                })) => {
                    saw_suback_rejection = true;
                }
                Ok(_) => {}
                Err(e) => panic!("v5 subscribe error: {:?}", e),
            }
        }
    })
    .await
    .expect("v5 subscribe timed out");

    assert!(saw_suback_rejection);

    timeout(TEST_TIMEOUT, broker_handle)
        .await
        .expect("broker task timed out")
        .expect("broker task panicked");
}

#[tokio::test]
async fn test_rumqttc_v5_unsubscribe_and_unsuback() {
    use rumqttc::v5::mqttbytes::v5::{Packet as PacketV5, UnsubAckReason};
    use rumqttc::v5::{
        AsyncClient as AsyncClientV5, Event as EventV5, MqttOptions as MqttOptionsV5,
    };

    let (port, broker_handle) = spawn_mock_broker(|mut framed| async move {
        assert!(matches!(
            framed.next().await.unwrap().unwrap(),
            MqttPacket::Connect(_)
        ));
        framed
            .send(MqttPacket::ConnAck(ConnAck::new(false, 0x00)))
            .await
            .unwrap();

        let unsub = match framed.next().await.unwrap().unwrap() {
            MqttPacket::Unsubscribe(u) => u,
            other => panic!("Expected UNSUBSCRIBE, got {:?}", other),
        };
        assert_eq!(unsub.filters, vec!["sensors/#".to_string()]);
        framed
            .send(MqttPacket::UnsubAck(UnsubAck {
                packet_id: unsub.packet_id,
                reason_codes: vec![0x00],
            }))
            .await
            .unwrap();
    })
    .await;

    let mut opts = MqttOptionsV5::new("v5-unsub-test", "127.0.0.1", port);
    opts.set_keep_alive(Duration::from_secs(30));
    let (client, mut eventloop) = AsyncClientV5::new(opts, 10);

    client.unsubscribe("sensors/#").await.unwrap();

    let mut saw_unsuback = false;
    timeout(TEST_TIMEOUT, async {
        while !saw_unsuback {
            match eventloop.poll().await {
                Ok(EventV5::Incoming(PacketV5::UnsubAck(ua))) => {
                    assert_eq!(ua.reasons, vec![UnsubAckReason::Success]);
                    saw_unsuback = true;
                }
                Ok(_) => {}
                Err(e) => panic!("v5 unsubscribe error: {:?}", e),
            }
        }
    })
    .await
    .expect("v5 unsubscribe timed out");

    assert!(saw_unsuback);

    timeout(TEST_TIMEOUT, broker_handle)
        .await
        .expect("broker task timed out")
        .expect("broker task panicked");
}
