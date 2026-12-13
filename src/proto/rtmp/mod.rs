use anyhow::anyhow;
use bytes::Bytes;

pub(crate) mod message;
pub(crate) mod tsmuxer;

pub(crate) const RTMP_PROTOCOL_VERSION: u8 = 3;
pub(crate) const HANDSHAKE_SIZE: usize = 1536;
pub(crate) const USER_CONTROL_PING_REQUEST: u16 = 6;
pub(crate) const USER_CONTROL_PING_RESPONSE: u16 = 7;

pub(crate) const MESSAGE_TYPE_SET_CHUNK_SIZE: u8 = 1;
pub(crate) const MESSAGE_TYPE_ABORT: u8 = 2;
pub(crate) const MESSAGE_TYPE_ACKNOWLEDGEMENT: u8 = 3;
pub(crate) const MESSAGE_TYPE_USER_CONTROL: u8 = 4;
pub(crate) const MESSAGE_TYPE_WINDOW_ACK_SIZE: u8 = 5;
pub(crate) const MESSAGE_TYPE_SET_PEER_BANDWIDTH: u8 = 6;
pub(crate) const MESSAGE_TYPE_AUDIO: u8 = 8;
pub(crate) const MESSAGE_TYPE_VIDEO: u8 = 9;
pub(crate) const MESSAGE_TYPE_DATA_AMF3: u8 = 15;
pub(crate) const MESSAGE_TYPE_DATA_AMF0: u8 = 18;
pub(crate) const MESSAGE_TYPE_SHARED_AMF3: u8 = 16;
pub(crate) const MESSAGE_TYPE_SHARED_AMF0: u8 = 19;
pub(crate) const MESSAGE_TYPE_COMMAND_AMF3: u8 = 17;
pub(crate) const MESSAGE_TYPE_COMMAND_AMF0: u8 = 20;
pub(crate) const MESSAGE_TYPE_AGGREGATE: u8 = 22;

pub(crate) const CSID_CONTROL: u8 = 2;
pub(crate) const CSID_COMMAND: u8 = 3;

pub(crate) const DEFAULT_CHUNK_SIZE: usize = 128;

pub fn amf0_number(n: f64) -> Vec<u8> {
    let mut bytes = vec![0x00];
    bytes.extend(n.to_be_bytes());
    bytes
}

pub fn amf0_boolean(b: bool) -> Vec<u8> {
    let mut bytes = vec![0x01];
    bytes.push(u8::from(b));
    bytes
}

pub fn amf0_string(s: &str) -> Vec<u8> {
    let mut bytes = vec![0x02];
    bytes.extend((s.len() as u16).to_be_bytes());
    bytes.extend(s.as_bytes());
    bytes
}

pub fn amf0_object(o: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut bytes = vec![0x03];
    o.iter().for_each(|(k, v)| {
        bytes.extend((k.len() as u16).to_be_bytes());
        bytes.extend(k.as_bytes());
        bytes.extend(v);
    });
    bytes.extend(&[0x00, 0x00, 0x09]);
    bytes
}

pub fn amf0_null() -> Vec<u8> {
    vec![0x05]
}

/// AMF0 string (marker 0x02). Повертає рядок і залишок буфера.
pub(crate) fn amf0_read_string(p: &[u8]) -> Option<(&str, &[u8])> {
    if *p.first()? != 0x02 {
        return None;
    }
    let len = u16::from_be_bytes([*p.get(1)?, *p.get(2)?]) as usize;
    let s = std::str::from_utf8(p.get(3..3 + len)?).ok()?;
    Some((s, &p[3 + len..]))
}

/// AMF0 number (marker 0x00). Повертає число і залишок буфера.
pub(crate) fn amf0_read_number(p: &[u8]) -> Option<(f64, &[u8])> {
    if *p.first()? != 0x00 {
        return None;
    }
    let b: [u8; 8] = p.get(1..9)?.try_into().ok()?;
    Some((f64::from_be_bytes(b), &p[9..]))
}
fn amf0_u16(p: &[u8], at: usize) -> Option<usize> {
    Some(u16::from_be_bytes([*p.get(at)?, *p.get(at + 1)?]) as usize)
}

fn amf0_u32(p: &[u8], at: usize) -> Option<usize> {
    Some(u32::from_be_bytes(p.get(at..at + 4)?.try_into().ok()?) as usize)
}

/// Пропускає одне AMF0-значення будь-якого типу. Повертає залишок буфера.
pub(crate) fn amf0_skip(p: &[u8]) -> Option<&[u8]> {
    match *p.first()? {
        0x00 => p.get(9..),                        // number
        0x01 => p.get(2..),                        // boolean
        0x02 => p.get(3 + amf0_u16(p, 1)?..),      // string
        0x03 => amf0_skip_properties(&p[1..]),     // object
        0x05 | 0x06 => p.get(1..),                 // null, undefined
        0x07 => p.get(3..),                        // reference
        0x08 => amf0_skip_properties(p.get(5..)?), // ECMA array (u32 count + properties)
        0x0A => {
            // strict array
            let mut rest = p.get(5..)?;
            for _ in 0..amf0_u32(p, 1)? {
                rest = amf0_skip(rest)?;
            }
            Some(rest)
        }
        0x0B => p.get(11..),                         // date
        0x0C | 0x0F => p.get(5 + amf0_u32(p, 1)?..), // long string, XML document
        _ => None,
    }
}

/// Пропускає пари key/value до object end (0x00 0x00 0x09).
fn amf0_skip_properties(mut p: &[u8]) -> Option<&[u8]> {
    loop {
        let key_len = amf0_u16(p, 0)?;
        if key_len == 0 && *p.get(2)? == 0x09 {
            return p.get(3..);
        }
        p = amf0_skip(p.get(2 + key_len..)?)?;
    }
}

/// Шукає рядкову властивість `key` в AMF0 object / ECMA array.
pub(crate) fn amf0_object_get_str(p: &[u8], key: &str) -> Option<String> {
    let mut rest = match *p.first()? {
        0x03 => &p[1..],
        0x08 => p.get(5..)?,
        _ => return None,
    };
    loop {
        let key_len = amf0_u16(rest, 0)?;
        if key_len == 0 && *rest.get(2)? == 0x09 {
            return None;
        }
        let k = rest.get(2..2 + key_len)?;
        let value = &rest[2 + key_len..];
        if k == key.as_bytes() {
            if let Some((s, _)) = amf0_read_string(value) {
                return Some(s.to_owned());
            }
        }
        rest = amf0_skip(value)?;
    }
}

pub fn be_u32(p: &[u8]) -> anyhow::Result<u32> {
    p.get(..4)
        .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
        .ok_or_else(|| anyhow!("RTMP: control message too short"))
}

pub type FourCc = [u8; 4];

#[derive(Debug)]
pub enum Vid {
    /// Sequence header: AVCDecoderConfigurationRecord (для hvc1 це hvcC)
    Config(Bytes),
    /// Кадр: NAL-блоки з префіксами довжини (AVCC). cts у мс, може бути від'ємним
    Frame {
        key: bool,
        cts: i32,
        data: Bytes,
    },
    End,
}

/// Знакове 24-бітне big-endian число
fn i24(b: &[u8]) -> i32 {
    (((b[0] as i32) << 16 | (b[1] as i32) << 8 | b[2] as i32) << 8) >> 8
}

/// Розбір тіла RTMP-повідомлення type 9 (тіло FLV video tag).
/// None = повідомлення обрізане, службове або з непідтримуваним кодеком: його пропускають.
pub fn parse_video(d: &Bytes) -> Option<(FourCc, Vid)> {
    let b0 = *d.first()?;

    if b0 & 0x80 != 0 {
        // ---- Enhanced RTMP ----
        let frame_type = (b0 >> 4) & 0x07;
        let packet_type = b0 & 0x0f;
        if frame_type == 5 {
            return None; // video command frame (початок/кінець seek)
        }
        let key = frame_type == 1;
        let fcc: FourCc = d.get(1..5)?.try_into().ok()?;
        let v = match packet_type {
            0 => Vid::Config(d.slice(5..)),
            1 => {
                // CodedFrames: cts (3 байти) є лише для AVC і HEVC
                if fcc == *b"avc1" || fcc == *b"hvc1" {
                    let cts = i24(d.get(5..8)?);
                    Vid::Frame {
                        key,
                        cts,
                        data: d.slice(8..),
                    }
                } else {
                    Vid::Frame {
                        key,
                        cts: 0,
                        data: d.slice(5..),
                    }
                }
            }
            2 => Vid::End,
            3 => Vid::Frame {
                key,
                cts: 0,
                data: d.slice(5..),
            }, // CodedFramesX
            _ => return None, // 4 Metadata, 5 MPEG2TSSequenceStart
        };
        return Some((fcc, v));
    }

    // ---- Legacy FLV ----
    if b0 & 0x0f != 7 {
        return None; // не AVC
    }
    let frame_type = b0 >> 4;
    if frame_type == 5 {
        return None; // video info/command frame
    }
    let key = frame_type == 1;
    let packet_type = *d.get(1)?;
    let cts = i24(d.get(2..5)?); // len >= 5 гарантовано, slice(5..) нижче безпечний
    let v = match packet_type {
        0 => Vid::Config(d.slice(5..)),
        1 => Vid::Frame {
            key,
            cts,
            data: d.slice(5..),
        },
        2 => Vid::End,
        _ => return None,
    };
    Some((*b"avc1", v))
}

#[derive(Debug)]
pub enum Aud {
    /// Sequence header: AudioSpecificConfig (мінімум 2 байти)
    Asc(Bytes),
    /// Один сирий AAC-кадр, без ADTS
    Raw(Bytes),
}

/// Розбір тіла RTMP-повідомлення type 8 (тіло FLV audio tag).
/// None = не AAC, службове, обрізане або порожнє: таке пропускають.
pub fn parse_audio(d: &Bytes) -> Option<Aud> {
    let b0 = *d.first()?;
    let sound_format = b0 >> 4;

    match sound_format {
        // ---- Legacy FLV: AAC ----
        10 => {
            let packet_type = *d.get(1)?;
            let body = d.slice(2..); // len >= 2 гарантовано перевіркою вище
            match packet_type {
                0 if body.len() >= 2 => Some(Aud::Asc(body)),
                1 if !body.is_empty() => Some(Aud::Raw(body)),
                _ => None,
            }
        }

        // ---- Enhanced RTMP audio: [9][audioPacketType 4b] + FourCC ----
        9 => {
            let packet_type = b0 & 0x0f;
            let fcc: [u8; 4] = d.get(1..5)?.try_into().ok()?;
            if fcc != *b"mp4a" {
                return None; // Opus, FLAC, AC-3 тощо: потребують окремої гілки
            }
            let body = d.slice(5..);
            match packet_type {
                0 if body.len() >= 2 => Some(Aud::Asc(body)), // SequenceStart
                1 if !body.is_empty() => Some(Aud::Raw(body)), // CodedFrames
                _ => None, // 2 SequenceEnd, 4 MultichannelConfig, 5 Multitrack
            }
        }

        // MP3 (2), PCM, Speex, Nellymoser тощо: lib.rs підтримує лише AAC
        _ => None,
    }
}
