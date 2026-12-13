use bytes::BytesMut;
use mqtt_frame::{MqttCodec, MqttError, ProtocolLevel};
use tokio_util::codec::Decoder;

/// Simple deterministic PRNG so fuzz/property runs are reproducible in CI.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_u8(&mut self) -> u8 {
        (self.next_u64() & 0xFF) as u8
    }

    fn gen_range(&mut self, max_exclusive: usize) -> usize {
        (self.next_u64() as usize) % max_exclusive
    }
}

fn sample_packets() -> Vec<(ProtocolLevel, Vec<u8>)> {
    vec![
        // CONNECT v3.1.1 (with will + user + pass)
        (
            ProtocolLevel::V311,
            vec![
                0x10, 31, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xCE, 0x00, 30, 0x00, 0x02,
                b'c', b'1', 0x00, 0x02, b'w', b't', 0x00, 0x02, b'w', b'p', 0x00, 0x01, b'u', 0x00,
                0x01, b'p', 0x00, 0x00, 0x00,
            ][..33]
                .to_vec(),
        ),
        // CONNECT v5 with props
        (
            ProtocolLevel::V5,
            vec![
                0x10, 20, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 60, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x0A, 0x00, 0x02, b'v', b'5',
            ],
        ),
        // PUBLISH v5 QoS 1 with properties
        (
            ProtocolLevel::V5,
            vec![
                0x32, 18, 0x00, 0x03, b'a', b'/', b'b', 0x00, 0x01, 0x05, 0x01, 0x01, 0x23, 0x00,
                0x02, b'h', b'i', b'!', 0x00, 0x00,
            ][..20]
                .to_vec(),
        ),
        // PUBACK v5
        (ProtocolLevel::V5, vec![0x40, 0x04, 0x00, 0x01, 0x99, 0x00]),
        // PUBREC / PUBREL / PUBCOMP v3.1.1
        (ProtocolLevel::V311, vec![0x50, 0x02, 0x00, 0x01]),
        (ProtocolLevel::V311, vec![0x62, 0x02, 0x00, 0x01]),
        (ProtocolLevel::V311, vec![0x70, 0x02, 0x00, 0x01]),
        // SUBSCRIBE v5
        (
            ProtocolLevel::V5,
            vec![
                0x82, 10, 0x00, 0x01, 0x02, 0x0B, 0x01, 0x00, 0x02, b'a', b'b', 0x01,
            ],
        ),
        // SUBACK v5
        (ProtocolLevel::V5, vec![0x90, 0x04, 0x00, 0x01, 0x00, 0x80]),
        // UNSUBSCRIBE v5
        (
            ProtocolLevel::V5,
            vec![0xA2, 0x07, 0x00, 0x01, 0x00, 0x00, 0x02, b'a', b'b'],
        ),
        // UNSUBACK v5
        (ProtocolLevel::V5, vec![0xB0, 0x04, 0x00, 0x01, 0x00, 0x00]),
        // PINGREQ / PINGRESP
        (ProtocolLevel::V311, vec![0xC0, 0x00]),
        (ProtocolLevel::V311, vec![0xD0, 0x00]),
        // DISCONNECT v5 with reason
        (ProtocolLevel::V5, vec![0xE0, 0x02, 0x87, 0x00]),
    ]
}

#[test]
fn regression_malformed_packets_return_err_never_panic() {
    let cases: &[(&str, ProtocolLevel, &[u8])] = &[
        // Previously panicked on unchecked get_u16()
        (
            "truncated CONNECT",
            ProtocolLevel::V311,
            &[0x10, 0x01, 0x00],
        ),
        // Declared topic length larger than packet body
        (
            "oversized PUBLISH topic length",
            ProtocolLevel::V311,
            &[0x30, 0x04, 0xFF, 0xFF, b'a', b'b'],
        ),
        // Declared v5 property length larger than packet
        (
            "oversized v5 properties length",
            ProtocolLevel::V5,
            &[0x30, 0x05, 0x00, 0x01, b't', 0x7F, 0x01],
        ),
        // 5-byte varint previously overflowed u32 multiplier
        (
            "5-byte varint",
            ProtocolLevel::V311,
            &[0x10, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F],
        ),
        // Invalid UTF-8 in topic
        (
            "invalid UTF-8 topic",
            ProtocolLevel::V311,
            &[0x30, 0x04, 0x00, 0x02, 0xFF, 0xFE],
        ),
        // Forbidden U+0000 null character in UTF-8 string (MQTT §1.5.4)
        (
            "NUL char in topic",
            ProtocolLevel::V311,
            &[0x30, 0x04, 0x00, 0x02, b'a', 0x00],
        ),
        // PUBLISH QoS 3 invalid
        (
            "PUBLISH QoS 3",
            ProtocolLevel::V311,
            &[0x36, 0x05, 0x00, 0x01, b't', 0x00, 0x01],
        ),
        // CONNECT reserved flag bit 0 must be 0
        (
            "CONNECT reserved bit set",
            ProtocolLevel::V311,
            &[
                0x10, 12, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x03, 0x00, 60, 0x00, 0x00,
            ],
        ),
        // Empty SUBSCRIBE filter list
        (
            "empty SUBSCRIBE",
            ProtocolLevel::V311,
            &[0x82, 0x02, 0x00, 0x01],
        ),
        // Invalid fixed header flags on PINGREQ
        ("PINGREQ bad flags", ProtocolLevel::V311, &[0xC1, 0x00]),
        // Property inner string overflows declared properties_len into payload
        (
            "v5 property escapes property section",
            ProtocolLevel::V5,
            &[
                0x30, 0x0B, 0x00, 0x01, b't', // topic "t"
                0x03, // props_len = 3
                0x03, 0x00, 0x10, // ContentType string len=16 > 3!
                b'A', b'B', b'C', b'D', b'E',
            ],
        ),
    ];

    for (name, level, bytes) in cases {
        let mut codec = MqttCodec::new();
        codec.protocol_level = *level;
        let mut buf = BytesMut::from(*bytes);
        let res = codec.decode(&mut buf);
        assert!(
            matches!(res, Err(MqttError::MalformedPacket(_))),
            "case '{}' returned {:?}, expected Err(MalformedPacket)",
            name,
            res
        );
    }
}

#[test]
fn exhaustive_truncations_across_packet_types_never_panic() {
    for (level, wire) in sample_packets() {
        for cut in 0..=wire.len() {
            for &first_byte_override in &[wire[0], wire[0] | 0x0F] {
                let mut codec = MqttCodec::new();
                codec.protocol_level = level;
                let mut mutated = wire[..cut].to_vec();
                if !mutated.is_empty() {
                    mutated[0] = first_byte_override;
                }
                let mut buf = BytesMut::from(&mutated[..]);
                let _ = codec.decode(&mut buf);
            }
        }
    }

    // All 16 packet types with small lengths 0..8
    for ptype in 0u8..16 {
        for flags in [0x00u8, 0x02, 0x0F] {
            for declared_len in 0u8..8 {
                for actual_len in 0usize..10 {
                    for &level in &[ProtocolLevel::V311, ProtocolLevel::V5] {
                        let mut codec = MqttCodec::new();
                        codec.protocol_level = level;
                        let mut buf = BytesMut::with_capacity(2 + actual_len);
                        buf.extend_from_slice(&[(ptype << 4) | flags, declared_len]);
                        buf.resize(2 + actual_len, 0x00);
                        let _ = codec.decode(&mut buf);
                    }
                }
            }
        }
    }
}

#[test]
fn property_fuzz_arbitrary_and_mutated_bytes_never_panic() {
    let mut rng = Rng(0xDEAD_BEEF_CAFE_BABEu64);
    let seeds = sample_packets();

    for i in 0..25_000 {
        let mut codec = if i % 5 == 0 {
            MqttCodec::with_max_packet_size(64)
        } else {
            MqttCodec::new()
        };
        codec.protocol_level = if i % 2 == 0 {
            ProtocolLevel::V5
        } else {
            ProtocolLevel::V311
        };

        let data: Vec<u8> = if i % 3 == 0 {
            // Mutate a real packet
            let (_, base) = &seeds[rng.gen_range(seeds.len())];
            let mut copy = base.clone();
            let mutations = 1 + rng.gen_range(4);
            for _ in 0..mutations {
                if !copy.is_empty() {
                    let idx = rng.gen_range(copy.len());
                    copy[idx] = rng.next_u8();
                }
            }
            copy
        } else {
            // Pure random bytes, biased toward valid-ish MQTT packet headers
            let len = rng.gen_range(80);
            let mut v = Vec::with_capacity(len);
            for j in 0..len {
                if j == 0 && i % 4 == 0 {
                    let pt = (1 + rng.gen_range(15)) as u8;
                    v.push((pt << 4) | (rng.next_u8() & 0x0F));
                } else {
                    v.push(rng.next_u8());
                }
            }
            v
        };

        // Feed whole buffer at once
        let mut buf = BytesMut::from(&data[..]);
        while !buf.is_empty() {
            match codec.decode(&mut buf) {
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => break,
            }
        }

        // Also feed 1 byte at a time on a fresh codec to stress partial-read paths
        if i < 3_000 {
            let mut inc = MqttCodec::new();
            inc.protocol_level = codec.protocol_level;
            let mut stream_buf = BytesMut::new();
            for &b in &data {
                stream_buf.extend_from_slice(&[b]);
                if let Err(_) | Ok(Some(_)) = inc.decode(&mut stream_buf) {
                    if inc.is_poisoned() {
                        break;
                    }
                }
            }
        }
    }
}
