use std::io::Cursor;

use bytes::{Buf, BufMut, Bytes};

use crate::error::MqttError;

/// Maximum value representable by an MQTT Variable Byte Integer (`0x0FFF_FFFF`).
pub const MAX_VAR_INT: u32 = 268_435_455;

/// Reads an MQTT variable length integer from a cursor without panicking or overflowing.
///
/// Returns `Ok(Some((value, bytes_read)))` when complete, `Ok(None)` when more bytes
/// are needed, or `Err(MqttError::MalformedPacket)` when malformed (> 4 bytes or non-minimal).
pub fn read_var_int(src: &mut Cursor<&[u8]>) -> Result<Option<(u32, usize)>, MqttError> {
    let chunk = src.chunk();
    let mut value: u32 = 0;

    for (idx, &encoded_byte) in chunk.iter().enumerate() {
        value |= ((encoded_byte & 0x7F) as u32) << (7 * idx);
        let bytes_read = idx + 1;

        if (encoded_byte & 0x80) == 0 {
            // MQTT §1.5.5: variable byte integers must use the minimum number of bytes.
            if bytes_read > 1 && encoded_byte == 0 {
                return Err(MqttError::MalformedPacket(
                    "Non-minimal Variable Byte Integer",
                ));
            }
            src.advance(bytes_read);
            return Ok(Some((value, bytes_read)));
        }

        if bytes_read == 4 {
            return Err(MqttError::MalformedPacket(
                "Malformed Variable Byte Integer",
            ));
        }
    }

    Ok(None)
}

/// Returns the encoded byte length (1..=4) of an MQTT variable byte integer.
pub fn var_int_len(value: u32) -> Result<usize, MqttError> {
    match value {
        0..=127 => Ok(1),
        128..=16_383 => Ok(2),
        16_384..=2_097_151 => Ok(3),
        2_097_152..=MAX_VAR_INT => Ok(4),
        _ => Err(MqttError::MalformedPacket(
            "Variable Byte Integer exceeds maximum",
        )),
    }
}

/// Writes an MQTT variable length integer to a buffer.
pub fn write_var_int<B: BufMut>(mut value: u32, dst: &mut B) -> Result<(), MqttError> {
    if value > MAX_VAR_INT {
        return Err(MqttError::MalformedPacket(
            "Variable Byte Integer exceeds maximum",
        ));
    }

    loop {
        let mut encoded_byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded_byte |= 128;
        }
        dst.put_u8(encoded_byte);
        if value == 0 {
            break;
        }
    }
    Ok(())
}

/// Reads a single byte from `cursor`, returning `MalformedPacket` if truncated.
pub fn read_u8(cursor: &mut Cursor<&[u8]>) -> Result<u8, MqttError> {
    if cursor.remaining() < 1 {
        return Err(MqttError::MalformedPacket("Unexpected end of packet"));
    }
    Ok(cursor.get_u8())
}

/// Reads a big-endian `u16` from `cursor`, returning `MalformedPacket` if truncated.
pub fn read_u16(cursor: &mut Cursor<&[u8]>) -> Result<u16, MqttError> {
    if cursor.remaining() < 2 {
        return Err(MqttError::MalformedPacket("Unexpected end of packet"));
    }
    Ok(cursor.get_u16())
}

/// Reads a big-endian `u32` from `cursor`, returning `MalformedPacket` if truncated.
pub fn read_u32(cursor: &mut Cursor<&[u8]>) -> Result<u32, MqttError> {
    if cursor.remaining() < 4 {
        return Err(MqttError::MalformedPacket("Unexpected end of packet"));
    }
    Ok(cursor.get_u32())
}

/// Advances `cursor` by `len` bytes after checking bounds.
pub fn skip_bytes(cursor: &mut Cursor<&[u8]>, len: usize) -> Result<(), MqttError> {
    if cursor.remaining() < len {
        return Err(MqttError::MalformedPacket(
            "Length exceeds remaining packet bytes",
        ));
    }
    cursor.advance(len);
    Ok(())
}

/// Reads `len` bytes from `cursor` after verifying availability (prevents oversized allocations).
pub fn read_bytes_vec(cursor: &mut Cursor<&[u8]>, len: usize) -> Result<Vec<u8>, MqttError> {
    if cursor.remaining() < len {
        return Err(MqttError::MalformedPacket(
            "Length exceeds remaining packet bytes",
        ));
    }
    let pos = cursor.position() as usize;
    let slice = &cursor.get_ref()[pos..pos + len];
    let out = slice.to_vec();
    cursor.advance(len);
    Ok(out)
}

/// Reads a length-prefixed (`u16`) binary data field into [`Bytes`].
pub fn read_binary_data(cursor: &mut Cursor<&[u8]>) -> Result<Bytes, MqttError> {
    let len = read_u16(cursor)? as usize;
    if cursor.remaining() < len {
        return Err(MqttError::MalformedPacket(
            "Binary field exceeds remaining packet bytes",
        ));
    }
    let pos = cursor.position() as usize;
    let data = Bytes::copy_from_slice(&cursor.get_ref()[pos..pos + len]);
    cursor.advance(len);
    Ok(data)
}

/// Reads a length-prefixed (`u16`) MQTT UTF-8 encoded string (MQTT §1.5.4).
///
/// Rejects truncated data, invalid UTF-8 sequences, and the forbidden null code point (`U+0000`).
pub fn read_mqtt_string(cursor: &mut Cursor<&[u8]>) -> Result<String, MqttError> {
    let len = read_u16(cursor)? as usize;
    if cursor.remaining() < len {
        return Err(MqttError::MalformedPacket(
            "String field exceeds remaining packet bytes",
        ));
    }
    let pos = cursor.position() as usize;
    let slice = &cursor.get_ref()[pos..pos + len];
    let s = std::str::from_utf8(slice).map_err(|_| MqttError::MalformedPacket("Invalid UTF-8"))?;
    if s.contains('\0') {
        return Err(MqttError::MalformedPacket(
            "UTF-8 string contains null character",
        ));
    }
    let owned = s.to_owned();
    cursor.advance(len);
    Ok(owned)
}

/// Writes a length-prefixed (`u16`) MQTT UTF-8 string to `dst`.
pub fn write_mqtt_string<B: BufMut>(s: &str, dst: &mut B) -> Result<(), MqttError> {
    if s.len() > u16::MAX as usize {
        return Err(MqttError::MalformedPacket("String exceeds 65535 bytes"));
    }
    if s.contains('\0') {
        return Err(MqttError::MalformedPacket(
            "UTF-8 string contains null character",
        ));
    }
    dst.put_u16(s.len() as u16);
    dst.put_slice(s.as_bytes());
    Ok(())
}
