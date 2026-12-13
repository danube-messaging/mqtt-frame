#[cfg(test)]
mod unit_tests {
    use std::io::Cursor;

    use bytes::BytesMut;
    use tokio_util::codec::{Decoder, Encoder};

    use crate::codec::MqttCodec;
    use crate::error::MqttError;
    use crate::packet::{
        ConnAck, ConnAckProperties, Disconnect, MqttPacket, Property, ProtocolLevel, PubAck,
        UnsubAck,
    };
    use crate::utils::{read_var_int, write_var_int, MAX_VAR_INT};

    #[test]
    fn test_decode_connect_v311() {
        let mut codec = MqttCodec::new();
        let mut buf = BytesMut::new();

        buf.extend_from_slice(&[0x10, 0x10]); // Type 1, remaining length 16
        buf.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
        buf.extend_from_slice(&[0x04]); // V311
        buf.extend_from_slice(&[0x02]); // Clean session
        buf.extend_from_slice(&[0x00, 0x3C]); // Keep alive 60
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Connect(connect)) => {
                assert_eq!(connect.protocol_level, ProtocolLevel::V311);
                assert_eq!(connect.client_id, "test");
                assert!(connect.clean_session);
                assert_eq!(connect.keep_alive, 60);
                assert!(connect.will.is_none());
                assert!(connect.username.is_none());
                assert!(connect.password.is_none());
                assert!(connect.properties.is_empty());
            }
            other => panic!("Failed to decode CONNECT packet: {:?}", other),
        }
    }

    #[test]
    fn test_decode_connect_v311_with_will_and_credentials() {
        let mut codec = MqttCodec::new();
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
        body.extend_from_slice(&[0x04]); // V311
                                         // Flags: username(0x80) | password(0x40) | will_retain(0x20) | will_qos=1(0x08) | will(0x04) | clean(0x02) = 0xEE
        body.extend_from_slice(&[0xEE]);
        body.extend_from_slice(&[0x00, 0x1E]); // keep_alive = 30
        body.extend_from_slice(&[0x00, 0x03, b'c', b'-', b'1']); // client_id
        body.extend_from_slice(&[0x00, 0x04, b'w', b'/', b't', b'1']); // will topic
        body.extend_from_slice(&[0x00, 0x04, b'd', b'e', b'a', b'd']); // will payload
        body.extend_from_slice(&[0x00, 0x05, b'd', b'e', b'v', b'-', b'1']); // username
        body.extend_from_slice(&[0x00, 0x03, 0xFF, 0x00, 0x41]); // binary password (valid in MQTT!)

        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x10]);
        write_var_int(body.len() as u32, &mut buf).unwrap();
        buf.extend_from_slice(&body);

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Connect(c)) => {
                assert_eq!(c.client_id, "c-1");
                assert_eq!(c.username.as_deref(), Some("dev-1"));
                assert_eq!(c.password.as_deref(), Some(&[0xFF, 0x00, 0x41][..]));
                let will = c.will.expect("expected will");
                assert_eq!(will.qos, 1);
                assert!(will.retain);
                assert_eq!(will.topic, "w/t1");
                assert_eq!(will.payload.as_ref(), b"dead");
            }
            other => panic!("unexpected packet: {:?}", other),
        }
    }

    #[test]
    fn test_decode_connect_v5_with_properties_will_and_password_only() {
        let mut codec = MqttCodec::new();
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
        body.extend_from_slice(&[0x05]); // V5
                                         // Password flag set WITHOUT username flag (valid in MQTT 5!), will QoS 0, clean start
                                         // 0x40 | 0x04 | 0x02 = 0x46
        body.extend_from_slice(&[0x46]);
        body.extend_from_slice(&[0x00, 0x3C]); // keep_alive = 60

        // CONNECT properties: SessionExpiryInterval(0x11) = 120, MaximumPacketSize(0x27) = 65536 -> 10 bytes
        body.extend_from_slice(&[10]);
        body.extend_from_slice(&[0x11, 0x00, 0x00, 0x00, 0x78]);
        body.extend_from_slice(&[0x27, 0x00, 0x01, 0x00, 0x00]);

        // Client ID
        body.extend_from_slice(&[0x00, 0x02, b'v', b'5']);
        // Will properties: WillDelayInterval(0x18) = 5 -> 5 bytes
        body.extend_from_slice(&[5, 0x18, 0x00, 0x00, 0x00, 0x05]);
        body.extend_from_slice(&[0x00, 0x04, b'l', b'w', b't', b'1']);
        body.extend_from_slice(&[0x00, 0x03, b'b', b'y', b'e']);
        // Password (JWT token)
        body.extend_from_slice(&[0x00, 0x07, b'j', b'w', b't', b'.', b'a', b'.', b'b']);

        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x10]);
        write_var_int(body.len() as u32, &mut buf).unwrap();
        buf.extend_from_slice(&body);

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Connect(c)) => {
                assert_eq!(c.protocol_level, ProtocolLevel::V5);
                assert_eq!(codec.protocol_level, ProtocolLevel::V5);
                assert_eq!(c.client_id, "v5");
                assert!(c.username.is_none());
                assert_eq!(c.password.as_deref(), Some(&b"jwt.a.b"[..]));
                assert_eq!(
                    c.properties,
                    vec![
                        Property::SessionExpiryInterval(120),
                        Property::MaximumPacketSize(65536),
                    ]
                );
                let will = c.will.unwrap();
                assert_eq!(will.properties, vec![Property::WillDelayInterval(5)]);
                assert_eq!(will.topic, "lwt1");
                assert_eq!(will.payload.as_ref(), b"bye");
            }
            other => panic!("unexpected packet: {:?}", other),
        }
    }

    #[test]
    fn test_decode_publish_qos1_zero_copy() {
        let mut codec = MqttCodec::new();
        let mut buf = BytesMut::new();

        buf.extend_from_slice(&[0x32, 0x0D]);
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);
        buf.extend_from_slice(&[0x00, 0x0A]);
        buf.extend_from_slice(b"hello");

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Publish(publish)) => {
                assert_eq!(publish.topic, "test");
                assert_eq!(publish.qos, 1);
                assert_eq!(publish.packet_id, Some(10));
                assert!(publish.properties.is_empty());
                assert_eq!(publish.payload.as_ref(), b"hello");
            }
            other => panic!("Failed to decode PUBLISH packet: {:?}", other),
        }
    }

    #[test]
    fn test_decode_publish_v5_with_properties() {
        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;
        let mut buf = BytesMut::new();

        buf.extend_from_slice(&[0x30, 21]);
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);
        buf.extend_from_slice(&[9]);
        buf.extend_from_slice(&[0x01, 0x01]);
        buf.extend_from_slice(&[0x03, 0x00, 0x04, b'J', b'S', b'O', b'N']);
        buf.extend_from_slice(b"hello");

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Publish(publish)) => {
                assert_eq!(publish.topic, "test");
                assert_eq!(publish.properties.len(), 2);
                assert_eq!(publish.properties[0], Property::PayloadFormatIndicator(1));
                assert_eq!(
                    publish.properties[1],
                    Property::ContentType("JSON".to_string())
                );
                assert_eq!(publish.payload.as_ref(), b"hello");
            }
            other => panic!("Failed to decode V5 PUBLISH packet: {:?}", other),
        }
    }

    #[test]
    fn test_connack_v5_wire_format_and_properties_roundtrip() {
        let mut encoder = MqttCodec::new();
        encoder.protocol_level = ProtocolLevel::V5;

        // 1. Minimal v5 CONNACK (no properties) must still emit property_length = 0 (remaining_len = 3)
        let mut wire_min = BytesMut::new();
        encoder
            .encode(
                MqttPacket::ConnAck(ConnAck::new(false, 0x00)),
                &mut wire_min,
            )
            .unwrap();
        assert_eq!(&wire_min[..], &[0x20, 0x03, 0x00, 0x00, 0x00]);

        let mut decoder = MqttCodec::new();
        decoder.protocol_level = ProtocolLevel::V5;
        assert_eq!(
            decoder.decode(&mut wire_min).unwrap(),
            Some(MqttPacket::ConnAck(ConnAck::new(false, 0x00)))
        );

        // 2. Full ConnAckProperties round-trip
        let props = ConnAckProperties::new()
            .with_maximum_qos(1)
            .with_retain_available(false)
            .with_maximum_packet_size(262_144)
            .with_topic_alias_maximum(64)
            .with_assigned_client_identifier("edge-auto-1")
            .with_reason_string("ok");

        let ack = ConnAck::new(true, 0x00).with_properties(props.clone());
        let mut wire_full = BytesMut::new();
        encoder
            .encode(MqttPacket::ConnAck(ack.clone()), &mut wire_full)
            .unwrap();

        assert_eq!(
            decoder.decode(&mut wire_full).unwrap(),
            Some(MqttPacket::ConnAck(ack))
        );
    }

    #[test]
    fn test_connack_v311_remains_4_bytes() {
        let mut encoder = MqttCodec::new();
        let mut buf = BytesMut::new();
        encoder
            .encode(MqttPacket::ConnAck(ConnAck::new(true, 0x00)), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], &[0x20, 0x02, 0x01, 0x00]);

        let mut decoder = MqttCodec::new();
        assert_eq!(
            decoder.decode(&mut buf).unwrap(),
            Some(MqttPacket::ConnAck(ConnAck::new(true, 0x00)))
        );
    }

    #[test]
    fn test_v5_subscribe_and_unsubscribe_skip_properties() {
        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;

        // SUBSCRIBE with SubscriptionIdentifier(0x0B) = 7 (2 bytes)
        let mut sub_buf = BytesMut::new();
        // remaining: 2(pid) + 1(prop_len=2) + 2(prop) + 2+3("a/b") + 1(opts) = 11
        sub_buf.extend_from_slice(&[0x82, 11]);
        sub_buf.extend_from_slice(&[0x00, 0x05]); // packet_id = 5
        sub_buf.extend_from_slice(&[0x02, 0x0B, 0x07]); // property len = 2, SubID = 7
        sub_buf.extend_from_slice(&[0x00, 0x03, b'a', b'/', b'b', 0x01]);

        match codec.decode(&mut sub_buf).unwrap() {
            Some(MqttPacket::Subscribe(sub)) => {
                assert_eq!(sub.packet_id, 5);
                assert_eq!(sub.filters, vec![("a/b".to_string(), 1)]);
            }
            other => panic!("Expected Subscribe, got {:?}", other),
        }

        // UNSUBSCRIBE with UserProperty(0x26) "k" -> "v" (1 + 2+1 + 2+1 = 7 bytes)
        let mut unsub_buf = BytesMut::new();
        // remaining: 2(pid) + 1(prop_len=7) + 7(prop) + 2+3("a/b") = 15
        unsub_buf.extend_from_slice(&[0xA2, 15]);
        unsub_buf.extend_from_slice(&[0x00, 0x09]); // packet_id = 9
        unsub_buf.extend_from_slice(&[0x07, 0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v']);
        unsub_buf.extend_from_slice(&[0x00, 0x03, b'a', b'/', b'b']);

        match codec.decode(&mut unsub_buf).unwrap() {
            Some(MqttPacket::Unsubscribe(u)) => {
                assert_eq!(u.packet_id, 9);
                assert_eq!(u.filters, vec!["a/b".to_string()]);
            }
            other => panic!("Expected Unsubscribe, got {:?}", other),
        }
    }

    #[test]
    fn test_v5_unsuback_puback_and_disconnect_roundtrip() {
        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;

        let mut buf = BytesMut::new();
        codec
            .encode(
                MqttPacket::PubAck(PubAck {
                    packet_id: 42,
                    reason_code: Some(0x99),
                }),
                &mut buf,
            )
            .unwrap();
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(MqttPacket::PubAck(PubAck {
                packet_id: 42,
                reason_code: Some(0x99),
            }))
        );

        codec
            .encode(
                MqttPacket::UnsubAck(UnsubAck {
                    packet_id: 12,
                    reason_codes: vec![0x00, 0x11],
                }),
                &mut buf,
            )
            .unwrap();
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(MqttPacket::UnsubAck(UnsubAck {
                packet_id: 12,
                reason_codes: vec![0x00, 0x11],
            }))
        );

        codec
            .encode(
                MqttPacket::Disconnect(Disconnect::with_reason(0x87)),
                &mut buf,
            )
            .unwrap();
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(MqttPacket::Disconnect(Disconnect::with_reason(0x87)))
        );

        codec
            .encode(MqttPacket::Disconnect(Disconnect::normal()), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], &[0xE0, 0x00]);
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(MqttPacket::Disconnect(Disconnect::normal()))
        );
    }

    #[test]
    fn test_var_int_boundaries_and_overflow_safety() {
        let boundaries = [
            0u32,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            MAX_VAR_INT,
        ];
        for &v in &boundaries {
            let mut buf = BytesMut::new();
            write_var_int(v, &mut buf).unwrap();
            let mut cursor = Cursor::new(&buf[..]);
            let (decoded, len) = read_var_int(&mut cursor).unwrap().unwrap();
            assert_eq!(decoded, v);
            assert_eq!(len, buf.len());
        }

        let mut overflow_out = BytesMut::new();
        assert!(matches!(
            write_var_int(MAX_VAR_INT + 1, &mut overflow_out),
            Err(MqttError::MalformedPacket(_))
        ));

        // 5-byte varint must return error without overflowing/panicking
        let five_bytes = [0xFF, 0xFF, 0xFF, 0xFF, 0x01];
        let mut cursor = Cursor::new(&five_bytes[..]);
        assert!(matches!(
            read_var_int(&mut cursor),
            Err(MqttError::MalformedPacket(_))
        ));

        // Non-minimal encoding (0x80 0x00 instead of 0x00) rejected
        let non_minimal = [0x80, 0x00];
        let mut cursor = Cursor::new(&non_minimal[..]);
        assert!(matches!(
            read_var_int(&mut cursor),
            Err(MqttError::MalformedPacket(_))
        ));
    }

    #[test]
    fn test_max_packet_size_rejects_oversized() {
        let mut codec = MqttCodec::with_max_packet_size(10);
        let mut buf = BytesMut::new();

        buf.extend_from_slice(&[0x32, 0x0D]);
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);
        buf.extend_from_slice(&[0x00, 0x0A]);
        buf.extend_from_slice(b"hello");

        match codec.decode(&mut buf) {
            Err(MqttError::PayloadTooLarge { size, limit }) => {
                assert_eq!(size, 13);
                assert_eq!(limit, 10);
            }
            other => panic!("Expected PayloadTooLarge, got: {:?}", other),
        }

        assert!(!codec.is_poisoned());
        assert!(buf.is_empty());
    }

    #[test]
    fn test_max_packet_size_partial_frame_poisons_codec() {
        let mut codec = MqttCodec::with_max_packet_size(10);
        let mut buf = BytesMut::new();

        // Header declares 100 bytes, only 4 bytes of body buffered so far
        buf.extend_from_slice(&[0x30, 100, 0x00, 0x01, b'a', b'b']);

        assert!(matches!(
            codec.decode(&mut buf),
            Err(MqttError::PayloadTooLarge {
                size: 100,
                limit: 10
            })
        ));
        assert!(codec.is_poisoned());

        // Subsequent reads refuse to desync the byte stream
        buf.extend_from_slice(&[0xC0, 0x00]);
        assert!(matches!(
            codec.decode(&mut buf),
            Err(MqttError::ProtocolError(_))
        ));
    }

    #[test]
    fn test_max_packet_size_accepts_within_limit() {
        let mut codec = MqttCodec::with_max_packet_size(20);
        let mut buf = BytesMut::new();

        buf.extend_from_slice(&[0x32, 0x0D]);
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);
        buf.extend_from_slice(&[0x00, 0x0A]);
        buf.extend_from_slice(b"hello");

        match codec.decode(&mut buf).unwrap() {
            Some(MqttPacket::Publish(publish)) => {
                assert_eq!(publish.topic, "test");
                assert_eq!(publish.payload.as_ref(), b"hello");
            }
            other => panic!("Expected Publish, got: {:?}", other),
        }
    }

    #[test]
    fn test_no_max_packet_size_accepts_any() {
        let mut codec = MqttCodec::new();
        assert!(codec.max_packet_size.is_none());

        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x32, 0x0D]);
        buf.extend_from_slice(&[0x00, 0x04, b't', b'e', b's', b't']);
        buf.extend_from_slice(&[0x00, 0x0A]);
        buf.extend_from_slice(b"hello");

        let result = codec.decode(&mut buf).unwrap();
        assert!(matches!(result, Some(MqttPacket::Publish(_))));
    }

    #[test]
    fn test_connack_v5_skips_unmodeled_valid_properties() {
        let mut props_wire = BytesMut::new();
        // Unmodeled valid v5 CONNACK properties + modeled ones mixed together:
        props_wire.extend_from_slice(&[0x21, 0x00, 0x10]); // Receive Maximum = 16
        props_wire.extend_from_slice(&[0x13, 0x00, 0x3C]); // Server Keep Alive = 60
        props_wire.extend_from_slice(&[0x11, 0x00, 0x00, 0x00, 0x78]); // Session Expiry = 120
        props_wire.extend_from_slice(&[0x28, 0x01]); // Wildcard Subscription Available = 1
        props_wire.extend_from_slice(&[0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v']); // UserProperty
        props_wire.extend_from_slice(&[0x1C, 0x00, 0x04, b'r', b'e', b'f', b'1']); // Server Ref
                                                                                   // Modeled properties:
        props_wire.extend_from_slice(&[0x24, 0x01]); // Maximum QoS = 1
        props_wire.extend_from_slice(&[0x22, 0x00, 0x20]); // Topic Alias Maximum = 32

        let mut wire = BytesMut::new();
        wire.extend_from_slice(&[0x20]);
        let rem_len = 2 + 1 + props_wire.len() as u32;
        write_var_int(rem_len, &mut wire).unwrap();
        wire.extend_from_slice(&[0x00, 0x00]); // ack flags, return_code=0
        write_var_int(props_wire.len() as u32, &mut wire).unwrap();
        wire.extend_from_slice(&props_wire);

        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;
        match codec.decode(&mut wire).unwrap() {
            Some(MqttPacket::ConnAck(ack)) => {
                assert_eq!(ack.return_code, 0);
                assert_eq!(ack.properties.maximum_qos, Some(1));
                assert_eq!(ack.properties.topic_alias_maximum, Some(32));
            }
            other => panic!("Expected ConnAck, got {:?}", other),
        }

        // Genuinely unknown property ID (0x7F) must still fail
        let mut bad_wire = BytesMut::from(&[0x20, 0x05, 0x00, 0x00, 0x02, 0x7F, 0x00][..]);
        assert!(matches!(
            codec.decode(&mut bad_wire),
            Err(MqttError::MalformedPacket(_))
        ));
    }

    #[test]
    fn test_v5_unsuback_empty_reason_codes_rejected() {
        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;
        let mut out = BytesMut::new();
        let res = codec.encode(
            MqttPacket::UnsubAck(UnsubAck {
                packet_id: 1,
                reason_codes: Vec::new(),
            }),
            &mut out,
        );
        assert!(matches!(res, Err(MqttError::MalformedPacket(_))));
        assert!(out.is_empty());
    }

    #[test]
    fn test_failed_encode_leaves_buffer_untouched() {
        let mut codec = MqttCodec::new();
        codec.protocol_level = ProtocolLevel::V5;

        let sentinel = [0xAAu8, 0xBB];
        let cases = vec![
            // Empty v5 UNSUBACK
            MqttPacket::UnsubAck(UnsubAck {
                packet_id: 1,
                reason_codes: Vec::new(),
            }),
            // Invalid CONNACK maximum_qos > 1
            MqttPacket::ConnAck(
                ConnAck::new(false, 0x00)
                    .with_properties(ConnAckProperties::new().with_maximum_qos(2)),
            ),
            // Invalid CONNACK maximum_packet_size == 0
            MqttPacket::ConnAck(
                ConnAck::new(false, 0x00)
                    .with_properties(ConnAckProperties::new().with_maximum_packet_size(0)),
            ),
            // Unsupported client packet encode
            MqttPacket::Publish(crate::packet::Publish {
                dup: false,
                qos: 0,
                retain: false,
                topic: "t".into(),
                packet_id: None,
                properties: Vec::new(),
                payload: bytes::Bytes::from_static(b"hi"),
            }),
        ];

        for pkt in cases {
            let mut out = BytesMut::from(&sentinel[..]);
            assert!(codec.encode(pkt, &mut out).is_err());
            assert_eq!(&out[..], &sentinel[..]);
        }
    }
}
