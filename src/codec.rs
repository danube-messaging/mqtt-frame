use std::io::Cursor;

use bytes::{Buf, BufMut, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::MqttError;
use crate::packet::{
    ConnAck, ConnAckProperties, Connect, Disconnect, LastWill, MqttPacket, Property, ProtocolLevel,
    PubAck, PubComp, PubRec, PubRel, Publish, SubAck, Subscribe, UnsubAck, Unsubscribe,
};
use crate::utils::{
    read_binary_data, read_bytes_vec, read_mqtt_string, read_u16, read_u32, read_u8, read_var_int,
    skip_bytes, var_int_len, write_mqtt_string, write_var_int,
};

pub struct MqttCodec {
    /// Tracks the protocol level negotiated during CONNECT.
    /// Defaults to V311 for the first packet.
    pub protocol_level: ProtocolLevel,
    /// Maximum allowed remaining length (bytes) for any MQTT packet.
    /// `None` = no limit (backward-compatible default).
    /// When exceeded, `decode()` returns `MqttError::PayloadTooLarge`
    /// **before** allocating memory for the packet body.
    pub max_packet_size: Option<usize>,
    /// Set if an oversized packet exceeded `max_packet_size` before all its bytes arrived,
    /// leaving the TCP byte stream at an unknown frame offset.
    poisoned: bool,
}

impl Default for MqttCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl MqttCodec {
    /// Creates a codec with no maximum packet size limit.
    ///
    /// For untrusted network connections, prefer [`MqttCodec::with_max_packet_size`]
    /// so a 5-byte fixed header cannot trigger up to 256 MiB of buffer reservation.
    pub fn new() -> Self {
        Self {
            protocol_level: ProtocolLevel::V311,
            max_packet_size: None,
            poisoned: false,
        }
    }

    /// Create a codec with a maximum packet size limit.
    ///
    /// Any packet whose `remaining_length` exceeds `max_size` is rejected
    /// at the decode level before memory is allocated.
    pub fn with_max_packet_size(max_size: usize) -> Self {
        Self {
            protocol_level: ProtocolLevel::V311,
            max_packet_size: Some(max_size),
            poisoned: false,
        }
    }

    /// Returns `true` if a partial oversized packet corrupted stream framing.
    /// Callers should close the connection once this returns `true`.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }
}

impl Decoder for MqttCodec {
    type Item = MqttPacket;
    type Error = MqttError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if self.poisoned {
            return Err(MqttError::ProtocolError(
                "codec stream poisoned after oversized partial packet".into(),
            ));
        }

        if src.is_empty() {
            return Ok(None);
        }

        let mut cursor = Cursor::new(&src[..]);
        let fixed_header = cursor.get_u8();
        let packet_type = fixed_header >> 4;
        let flags = fixed_header & 0x0F;

        let remaining_length = match read_var_int(&mut cursor)? {
            Some((len, _)) => len as usize,
            None => return Ok(None), // Not enough data for length
        };

        let header_len = cursor.position() as usize;
        let total_len = header_len + remaining_length;

        // Enforce max packet size BEFORE allocating memory.
        // This prevents a single oversized PUBLISH from exhausting server RAM.
        if let Some(max) = self.max_packet_size {
            if remaining_length > max {
                if src.len() >= total_len {
                    // Entire oversized packet is buffered; drain it so stream stays aligned.
                    src.advance(total_len);
                } else {
                    // Remainder has not arrived yet; connection must be closed.
                    src.clear();
                    self.poisoned = true;
                }
                return Err(MqttError::PayloadTooLarge {
                    size: remaining_length,
                    limit: max,
                });
            }
        }

        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None); // Wait for more data
        }

        // Validate fixed-header flags before parsing body.
        match packet_type {
            1 | 2 | 4 | 5 | 7 | 9 | 11 | 12 | 13 | 14 if flags != 0 => {
                return Err(MqttError::MalformedPacket("Invalid fixed header flags"));
            }
            6 | 8 | 10 if flags != 0x02 => {
                return Err(MqttError::MalformedPacket("Invalid fixed header flags"));
            }
            3 => {
                let qos = (flags & 0x06) >> 1;
                if qos == 3 {
                    return Err(MqttError::MalformedPacket("Invalid PUBLISH QoS level 3"));
                }
            }
            _ => {}
        }

        // We have the full packet. Slice it out using zero-copy.
        let packet_bytes = src.split_to(total_len).freeze();
        let mut payload_cursor = Cursor::new(&packet_bytes[header_len..]);

        let packet = match packet_type {
            1 => decode_connect(&mut payload_cursor, &mut self.protocol_level)?,
            2 => decode_connack(&mut payload_cursor, self.protocol_level)?,
            3 => {
                let dup = (flags & 0x08) != 0;
                let qos = (flags & 0x06) >> 1;
                let retain = (flags & 0x01) != 0;

                let topic = read_mqtt_string(&mut payload_cursor)?;
                let packet_id = if qos > 0 {
                    Some(read_u16(&mut payload_cursor)?)
                } else {
                    None
                };

                let properties = if self.protocol_level == ProtocolLevel::V5 {
                    read_and_parse_properties(&mut payload_cursor)?
                } else {
                    Vec::new()
                };

                let payload_start = header_len + payload_cursor.position() as usize;
                let payload = packet_bytes.slice(payload_start..total_len);

                MqttPacket::Publish(Publish {
                    dup,
                    qos,
                    retain,
                    topic,
                    packet_id,
                    properties,
                    payload,
                })
            }
            4 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                let reason_code =
                    if self.protocol_level == ProtocolLevel::V5 && payload_cursor.has_remaining() {
                        let rc = read_u8(&mut payload_cursor)?;
                        skip_optional_v5_properties(&mut payload_cursor)?;
                        Some(rc)
                    } else {
                        None
                    };
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PubAck(PubAck {
                    packet_id,
                    reason_code,
                })
            }
            5 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 && payload_cursor.has_remaining() {
                    let _rc = read_u8(&mut payload_cursor)?;
                    skip_optional_v5_properties(&mut payload_cursor)?;
                }
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PubRec(PubRec { packet_id })
            }
            6 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 && payload_cursor.has_remaining() {
                    let _rc = read_u8(&mut payload_cursor)?;
                    skip_optional_v5_properties(&mut payload_cursor)?;
                }
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PubRel(PubRel { packet_id })
            }
            7 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 && payload_cursor.has_remaining() {
                    let _rc = read_u8(&mut payload_cursor)?;
                    skip_optional_v5_properties(&mut payload_cursor)?;
                }
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PubComp(PubComp { packet_id })
            }
            8 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 {
                    skip_required_v5_properties(&mut payload_cursor)?;
                }
                let mut filters = Vec::new();
                while payload_cursor.has_remaining() {
                    let topic = read_mqtt_string(&mut payload_cursor)?;
                    let opts = read_u8(&mut payload_cursor)?;
                    let reserved_mask = if self.protocol_level == ProtocolLevel::V5 {
                        0xC0
                    } else {
                        0xFC
                    };
                    if (opts & reserved_mask) != 0 {
                        return Err(MqttError::MalformedPacket(
                            "Invalid SUBSCRIBE option reserved bits",
                        ));
                    }
                    let qos = opts & 0x03;
                    if qos == 3 {
                        return Err(MqttError::MalformedPacket("Invalid SUBSCRIBE QoS level 3"));
                    }
                    filters.push((topic, qos));
                }
                if filters.is_empty() {
                    return Err(MqttError::MalformedPacket(
                        "SUBSCRIBE must contain at least one topic filter",
                    ));
                }
                MqttPacket::Subscribe(Subscribe { packet_id, filters })
            }
            9 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 {
                    skip_required_v5_properties(&mut payload_cursor)?;
                }
                let mut return_codes = Vec::new();
                while payload_cursor.has_remaining() {
                    return_codes.push(read_u8(&mut payload_cursor)?);
                }
                if return_codes.is_empty() {
                    return Err(MqttError::MalformedPacket(
                        "SUBACK must contain at least one return code",
                    ));
                }
                MqttPacket::SubAck(SubAck {
                    packet_id,
                    return_codes,
                })
            }
            10 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                if self.protocol_level == ProtocolLevel::V5 {
                    skip_required_v5_properties(&mut payload_cursor)?;
                }
                let mut filters = Vec::new();
                while payload_cursor.has_remaining() {
                    filters.push(read_mqtt_string(&mut payload_cursor)?);
                }
                if filters.is_empty() {
                    return Err(MqttError::MalformedPacket(
                        "UNSUBSCRIBE must contain at least one topic filter",
                    ));
                }
                MqttPacket::Unsubscribe(Unsubscribe { packet_id, filters })
            }
            11 => {
                let packet_id = read_u16(&mut payload_cursor)?;
                let mut reason_codes = Vec::new();
                if self.protocol_level == ProtocolLevel::V5 {
                    skip_required_v5_properties(&mut payload_cursor)?;
                    while payload_cursor.has_remaining() {
                        reason_codes.push(read_u8(&mut payload_cursor)?);
                    }
                    if reason_codes.is_empty() {
                        return Err(MqttError::MalformedPacket(
                            "MQTT v5 UNSUBACK must contain at least one reason code",
                        ));
                    }
                } else {
                    ensure_consumed(&payload_cursor)?;
                }
                MqttPacket::UnsubAck(UnsubAck {
                    packet_id,
                    reason_codes,
                })
            }
            12 => {
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PingReq
            }
            13 => {
                ensure_consumed(&payload_cursor)?;
                MqttPacket::PingResp
            }
            14 => {
                let reason_code =
                    if self.protocol_level == ProtocolLevel::V5 && payload_cursor.has_remaining() {
                        let rc = read_u8(&mut payload_cursor)?;
                        skip_optional_v5_properties(&mut payload_cursor)?;
                        Some(rc)
                    } else {
                        None
                    };
                ensure_consumed(&payload_cursor)?;
                MqttPacket::Disconnect(Disconnect { reason_code })
            }
            _ => {
                return Err(MqttError::ProtocolError(format!(
                    "Unsupported packet type: {}",
                    packet_type
                )))
            }
        };

        Ok(Some(packet))
    }
}

fn ensure_consumed(cursor: &Cursor<&[u8]>) -> Result<(), MqttError> {
    if cursor.has_remaining() {
        return Err(MqttError::MalformedPacket("Trailing bytes in packet"));
    }
    Ok(())
}

fn read_v5_props_len(cursor: &mut Cursor<&[u8]>) -> Result<usize, MqttError> {
    let props_len = match read_var_int(cursor)? {
        Some((len, _)) => len as usize,
        None => {
            return Err(MqttError::MalformedPacket(
                "Incomplete v5 properties length",
            ))
        }
    };
    if cursor.remaining() < props_len {
        return Err(MqttError::MalformedPacket(
            "Properties length exceeds packet",
        ));
    }
    Ok(props_len)
}

fn skip_required_v5_properties(cursor: &mut Cursor<&[u8]>) -> Result<(), MqttError> {
    let props_len = read_v5_props_len(cursor)?;
    skip_bytes(cursor, props_len)
}

fn skip_optional_v5_properties(cursor: &mut Cursor<&[u8]>) -> Result<(), MqttError> {
    if cursor.has_remaining() {
        skip_required_v5_properties(cursor)?;
    }
    Ok(())
}

fn read_and_parse_properties(cursor: &mut Cursor<&[u8]>) -> Result<Vec<Property>, MqttError> {
    let props_len = read_v5_props_len(cursor)?;
    parse_properties(cursor, props_len)
}

fn decode_connect(
    cursor: &mut Cursor<&[u8]>,
    codec_level: &mut ProtocolLevel,
) -> Result<MqttPacket, MqttError> {
    let protocol_name = read_mqtt_string(cursor)?;
    if protocol_name == "MQIsdp" {
        return Err(MqttError::UnsupportedVersion);
    }
    if protocol_name != "MQTT" {
        return Err(MqttError::MalformedPacket("Invalid protocol name"));
    }

    let protocol_level = match read_u8(cursor)? {
        4 => ProtocolLevel::V311,
        5 => ProtocolLevel::V5,
        _ => return Err(MqttError::UnsupportedVersion),
    };

    let connect_flags = read_u8(cursor)?;
    if (connect_flags & 0x01) != 0 {
        return Err(MqttError::MalformedPacket(
            "Reserved CONNECT flag must be 0",
        ));
    }

    let clean_session = (connect_flags & 0x02) != 0;
    let will_flag = (connect_flags & 0x04) != 0;
    let will_qos = (connect_flags & 0x18) >> 3;
    let will_retain = (connect_flags & 0x20) != 0;
    let password_flag = (connect_flags & 0x40) != 0;
    let username_flag = (connect_flags & 0x80) != 0;

    if !will_flag && (will_qos != 0 || will_retain) {
        return Err(MqttError::MalformedPacket(
            "Will QoS and Will Retain must be 0 when Will Flag is 0",
        ));
    }
    if will_flag && will_qos == 3 {
        return Err(MqttError::MalformedPacket("Invalid Will QoS level 3"));
    }
    if protocol_level == ProtocolLevel::V311 && password_flag && !username_flag {
        return Err(MqttError::MalformedPacket(
            "MQTT 3.1.1 Password Flag requires User Name Flag",
        ));
    }

    let keep_alive = read_u16(cursor)?;

    let properties = if protocol_level == ProtocolLevel::V5 {
        read_and_parse_properties(cursor)?
    } else {
        Vec::new()
    };

    let client_id = read_mqtt_string(cursor)?;

    let will = if will_flag {
        let will_properties = if protocol_level == ProtocolLevel::V5 {
            read_and_parse_properties(cursor)?
        } else {
            Vec::new()
        };
        let topic = read_mqtt_string(cursor)?;
        let payload = read_binary_data(cursor)?;
        Some(LastWill {
            qos: will_qos,
            retain: will_retain,
            topic,
            payload,
            properties: will_properties,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(read_mqtt_string(cursor)?)
    } else {
        None
    };

    let password = if password_flag {
        Some(read_binary_data(cursor)?)
    } else {
        None
    };

    ensure_consumed(cursor)?;

    // Self-update the codec's protocol level for subsequent packets on this connection.
    *codec_level = protocol_level;

    Ok(MqttPacket::Connect(Connect {
        protocol_level,
        client_id,
        clean_session,
        keep_alive,
        will,
        username,
        password,
        properties,
    }))
}

fn decode_connack(
    cursor: &mut Cursor<&[u8]>,
    protocol_level: ProtocolLevel,
) -> Result<MqttPacket, MqttError> {
    let ack_flags = read_u8(cursor)?;
    if (ack_flags & 0xFE) != 0 {
        return Err(MqttError::MalformedPacket(
            "Invalid CONNACK acknowledge flags",
        ));
    }
    let session_present = (ack_flags & 0x01) != 0;
    let return_code = read_u8(cursor)?;

    let properties = if protocol_level == ProtocolLevel::V5 {
        let props_len = read_v5_props_len(cursor)?;
        parse_connack_properties(cursor, props_len)?
    } else {
        ConnAckProperties::default()
    };

    ensure_consumed(cursor)?;

    Ok(MqttPacket::ConnAck(ConnAck {
        session_present,
        return_code,
        properties,
    }))
}

impl Encoder<MqttPacket> for MqttCodec {
    type Error = MqttError;

    fn encode(&mut self, item: MqttPacket, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let start = dst.len();
        if let Err(err) = self.encode_inner(item, dst) {
            dst.truncate(start);
            return Err(err);
        }
        Ok(())
    }
}

impl MqttCodec {
    fn encode_inner(&mut self, item: MqttPacket, dst: &mut BytesMut) -> Result<(), MqttError> {
        match item {
            MqttPacket::ConnAck(connack) => {
                dst.put_u8(0x20); // Type 2 (CONNACK)
                if self.protocol_level == ProtocolLevel::V5 {
                    let mut props_buf = BytesMut::new();
                    encode_connack_properties(&connack.properties, &mut props_buf)?;
                    let props_len = props_buf.len() as u32;
                    let remaining_len = 2 + var_int_len(props_len)? as u32 + props_len;
                    write_var_int(remaining_len, dst)?;
                    dst.put_u8(if connack.session_present { 1 } else { 0 });
                    dst.put_u8(connack.return_code);
                    write_var_int(props_len, dst)?;
                    dst.extend_from_slice(&props_buf);
                } else {
                    dst.put_u8(2); // Remaining length is always 2 for v3.1.1
                    dst.put_u8(if connack.session_present { 1 } else { 0 });
                    dst.put_u8(connack.return_code);
                }
            }
            MqttPacket::PingResp => {
                dst.put_u8(0xD0); // Type 13 (PINGRESP)
                dst.put_u8(0); // Remaining length is 0
            }
            MqttPacket::PubAck(puback) => {
                dst.put_u8(0x40);
                if self.protocol_level == ProtocolLevel::V5 {
                    let reason = puback.reason_code.unwrap_or(0x00);
                    if reason == 0x00 {
                        // MQTT v5 §3.4.2.1: if Reason Code is 0x00 and there
                        // are no Properties, the Reason Code and Property
                        // Length can be omitted (short form).
                        dst.put_u8(2); // Remaining length: 2 (packet_id only)
                        dst.put_u16(puback.packet_id);
                    } else {
                        // Non-success: include reason code + empty properties
                        dst.put_u8(4); // Remaining length: 2 (ID) + 1 (reason) + 1 (props=0)
                        dst.put_u16(puback.packet_id);
                        dst.put_u8(reason);
                        dst.put_u8(0); // 0 Properties
                    }
                } else {
                    // MQTT v3.1.1: no reason code
                    dst.put_u8(2); // Remaining length: 2 (ID)
                    dst.put_u16(puback.packet_id);
                }
            }
            MqttPacket::PubRec(pubrec) => {
                dst.put_u8(0x50);
                dst.put_u8(2);
                dst.put_u16(pubrec.packet_id);
            }
            MqttPacket::PubRel(pubrel) => {
                dst.put_u8(0x62);
                dst.put_u8(2);
                dst.put_u16(pubrel.packet_id);
            }
            MqttPacket::PubComp(pubcomp) => {
                dst.put_u8(0x70);
                dst.put_u8(2);
                dst.put_u16(pubcomp.packet_id);
            }
            MqttPacket::SubAck(suback) => {
                dst.put_u8(0x90);
                let props_len = if self.protocol_level == ProtocolLevel::V5 {
                    1
                } else {
                    0
                };
                let remaining_len = 2 + suback.return_codes.len() as u32 + props_len;
                write_var_int(remaining_len, dst)?;
                dst.put_u16(suback.packet_id);

                if self.protocol_level == ProtocolLevel::V5 {
                    dst.put_u8(0); // 0 Properties
                }

                for rc in suback.return_codes {
                    dst.put_u8(rc);
                }
            }
            MqttPacket::UnsubAck(unsuback) => {
                dst.put_u8(0xB0);
                if self.protocol_level == ProtocolLevel::V5 {
                    if unsuback.reason_codes.is_empty() {
                        return Err(MqttError::MalformedPacket(
                            "MQTT v5 UNSUBACK requires at least one reason code",
                        ));
                    }
                    let remaining_len = 2 + 1 + unsuback.reason_codes.len() as u32;
                    write_var_int(remaining_len, dst)?;
                    dst.put_u16(unsuback.packet_id);
                    dst.put_u8(0); // 0 Properties
                    for rc in unsuback.reason_codes {
                        dst.put_u8(rc);
                    }
                } else {
                    dst.put_u8(2);
                    dst.put_u16(unsuback.packet_id);
                }
            }
            MqttPacket::PingReq => {
                dst.put_u8(0xC0);
                dst.put_u8(0);
            }
            MqttPacket::Disconnect(disconnect) => {
                dst.put_u8(0xE0);
                if self.protocol_level == ProtocolLevel::V5 {
                    let reason = disconnect.reason_code.unwrap_or(0x00);
                    if reason == 0x00 {
                        dst.put_u8(0); // Short form for normal disconnection
                    } else {
                        dst.put_u8(2); // 1 (reason code) + 1 (0 properties)
                        dst.put_u8(reason);
                        dst.put_u8(0);
                    }
                } else {
                    dst.put_u8(0);
                }
            }
            _ => {
                return Err(MqttError::ProtocolError(
                    "Packet encoding not implemented for this type".into(),
                ))
            }
        }
        Ok(())
    }
}

fn encode_connack_properties(
    props: &ConnAckProperties,
    dst: &mut BytesMut,
) -> Result<(), MqttError> {
    if let Some(ref assigned_id) = props.assigned_client_identifier {
        dst.put_u8(0x12);
        write_mqtt_string(assigned_id, dst)?;
    }
    if let Some(ref reason) = props.reason_string {
        dst.put_u8(0x1F);
        write_mqtt_string(reason, dst)?;
    }
    if let Some(topic_alias_max) = props.topic_alias_maximum {
        dst.put_u8(0x22);
        dst.put_u16(topic_alias_max);
    }
    if let Some(max_qos) = props.maximum_qos {
        if max_qos > 1 {
            return Err(MqttError::MalformedPacket(
                "CONNACK Maximum QoS must be 0 or 1",
            ));
        }
        dst.put_u8(0x24);
        dst.put_u8(max_qos);
    }
    if let Some(retain_available) = props.retain_available {
        dst.put_u8(0x25);
        dst.put_u8(u8::from(retain_available));
    }
    if let Some(max_packet_size) = props.maximum_packet_size {
        if max_packet_size == 0 {
            return Err(MqttError::MalformedPacket(
                "CONNACK Maximum Packet Size cannot be 0",
            ));
        }
        dst.put_u8(0x27);
        dst.put_u32(max_packet_size);
    }
    Ok(())
}

fn parse_connack_properties(
    cursor: &mut Cursor<&[u8]>,
    length: usize,
) -> Result<ConnAckProperties, MqttError> {
    if cursor.remaining() < length {
        return Err(MqttError::MalformedPacket(
            "Properties length exceeds remaining packet",
        ));
    }
    let pos = cursor.position() as usize;
    let slice = &cursor.get_ref()[pos..pos + length];
    let mut sub = Cursor::new(slice);
    let mut props = ConnAckProperties::default();

    while sub.has_remaining() {
        let identifier = match read_var_int(&mut sub)? {
            Some((id, _)) => id,
            None => return Err(MqttError::MalformedPacket("Incomplete property identifier")),
        };
        match identifier {
            0x12 => props.assigned_client_identifier = Some(read_mqtt_string(&mut sub)?),
            0x1F => props.reason_string = Some(read_mqtt_string(&mut sub)?),
            0x22 => props.topic_alias_maximum = Some(read_u16(&mut sub)?),
            0x24 => props.maximum_qos = Some(read_u8(&mut sub)?),
            0x25 => {
                let b = read_u8(&mut sub)?;
                if b > 1 {
                    return Err(MqttError::MalformedPacket("Invalid Retain Available value"));
                }
                props.retain_available = Some(b == 1);
            }
            0x27 => props.maximum_packet_size = Some(read_u32(&mut sub)?),
            // Valid MQTT v5.0 CONNACK properties not modeled in ConnAckProperties: parse & skip safely.
            0x11 => {
                let _ = read_u32(&mut sub)?; // Session Expiry Interval
            }
            0x13 => {
                let _ = read_u16(&mut sub)?; // Server Keep Alive
            }
            0x15 | 0x1A | 0x1C => {
                let _ = read_mqtt_string(&mut sub)?; // Auth Method / Response Info / Server Ref
            }
            0x16 => {
                let _ = read_binary_data(&mut sub)?; // Authentication Data
            }
            0x21 => {
                let _ = read_u16(&mut sub)?; // Receive Maximum
            }
            0x26 => {
                let _ = read_mqtt_string(&mut sub)?; // User Property key
                let _ = read_mqtt_string(&mut sub)?; // User Property value
            }
            0x28..=0x2A => {
                let b = read_u8(&mut sub)?; // Wildcard / Sub ID / Shared Sub Available
                if b > 1 {
                    return Err(MqttError::MalformedPacket(
                        "Invalid boolean CONNACK property value",
                    ));
                }
            }
            _ => return Err(MqttError::MalformedPacket("Unknown property identifier")),
        }
    }

    cursor.advance(length);
    Ok(props)
}

/// Parses `length` bytes of MQTT v5.0 properties using a bounded sub-slice cursor.
pub fn parse_properties(
    cursor: &mut Cursor<&[u8]>,
    length: usize,
) -> Result<Vec<Property>, MqttError> {
    if cursor.remaining() < length {
        return Err(MqttError::MalformedPacket(
            "Properties length exceeds remaining packet",
        ));
    }

    let pos = cursor.position() as usize;
    let slice = &cursor.get_ref()[pos..pos + length];
    let mut sub = Cursor::new(slice);
    let mut properties = Vec::new();

    while sub.has_remaining() {
        let identifier = match read_var_int(&mut sub)? {
            Some((id, _)) => id,
            None => return Err(MqttError::MalformedPacket("Incomplete property identifier")),
        };
        match identifier {
            0x01 => properties.push(Property::PayloadFormatIndicator(read_u8(&mut sub)?)),
            0x02 => properties.push(Property::MessageExpiryInterval(read_u32(&mut sub)?)),
            0x03 => properties.push(Property::ContentType(read_mqtt_string(&mut sub)?)),
            0x08 => properties.push(Property::ResponseTopic(read_mqtt_string(&mut sub)?)),
            0x09 => {
                let len = read_u16(&mut sub)? as usize;
                properties.push(Property::CorrelationData(read_bytes_vec(&mut sub, len)?));
            }
            0x0B => {
                let (sub_id, _) = read_var_int(&mut sub)?.ok_or(MqttError::MalformedPacket(
                    "Incomplete Subscription Identifier",
                ))?;
                properties.push(Property::SubscriptionIdentifier(sub_id));
            }
            0x11 => properties.push(Property::SessionExpiryInterval(read_u32(&mut sub)?)),
            0x12 => properties.push(Property::AssignedClientIdentifier(read_mqtt_string(
                &mut sub,
            )?)),
            0x15 => properties.push(Property::AuthenticationMethod(read_mqtt_string(&mut sub)?)),
            0x16 => {
                let len = read_u16(&mut sub)? as usize;
                properties.push(Property::AuthenticationData(read_bytes_vec(&mut sub, len)?));
            }
            0x17 => properties.push(Property::RequestProblemInformation(read_u8(&mut sub)?)),
            0x18 => properties.push(Property::WillDelayInterval(read_u32(&mut sub)?)),
            0x19 => properties.push(Property::RequestResponseInformation(read_u8(&mut sub)?)),
            0x1F => properties.push(Property::ReasonString(read_mqtt_string(&mut sub)?)),
            0x21 => properties.push(Property::ReceiveMaximum(read_u16(&mut sub)?)),
            0x22 => properties.push(Property::TopicAliasMaximum(read_u16(&mut sub)?)),
            0x23 => properties.push(Property::TopicAlias(read_u16(&mut sub)?)),
            0x24 => properties.push(Property::MaximumQoS(read_u8(&mut sub)?)),
            0x25 => properties.push(Property::RetainAvailable(read_u8(&mut sub)?)),
            0x26 => {
                let key = read_mqtt_string(&mut sub)?;
                let val = read_mqtt_string(&mut sub)?;
                properties.push(Property::UserProperty(key, val));
            }
            0x27 => properties.push(Property::MaximumPacketSize(read_u32(&mut sub)?)),
            _ => return Err(MqttError::MalformedPacket("Unknown property identifier")),
        }
    }

    cursor.advance(length);
    Ok(properties)
}
