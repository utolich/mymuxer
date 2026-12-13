use crate::proto::rtmp;
use anyhow::anyhow;
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Duration, timeout};
use tokio_util::sync::CancellationToken;

const RTMP_IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct RtmpMessage {
    pub csid: u32,
    pub timestamp: u32,
    pub msg_type: u8,
    pub stream_id: u32,
    pub payload: Bytes,
}

#[derive(Debug, Default)]
struct ChunkStream {
    timestamp: u32,
    ts_delta: u32,
    msg_len: usize,
    msg_type: u8,
    stream_id: u32,
    extended_ts: bool,
    buf: BytesMut,
}

#[derive(Debug)]
struct ChunkReader {
    chunk_size: usize,
    streams: HashMap<u32, ChunkStream>,
    pub bytes_read: u64,
}

impl ChunkReader {
    pub fn new() -> Self {
        Self {
            chunk_size: rtmp::DEFAULT_CHUNK_SIZE,
            streams: HashMap::new(),
            bytes_read: 0,
        }
    }

    pub async fn read_message(
        &mut self,
        r: &mut TcpStream,
        cancel: CancellationToken,
    ) -> anyhow::Result<RtmpMessage> {
        loop {
            let Some(msg) = self.read_chunk(r, cancel.clone()).await? else {
                continue;
            };

            match msg.msg_type {
                rtmp::MESSAGE_TYPE_SET_CHUNK_SIZE => {
                    let size = rtmp::be_u32(&msg.payload)? & 0x7FFF_FFFF;
                    if size == 0 {
                        return Err(anyhow!("RTMP: invalid chunk size 0"));
                    }
                    self.chunk_size = size as usize;
                }
                rtmp::MESSAGE_TYPE_ABORT => {
                    let csid = rtmp::be_u32(&msg.payload)?;
                    if let Some(cs) = self.streams.get_mut(&csid) {
                        cs.buf.clear();
                    }
                }
                _ => return Ok(msg),
            }
        }
    }

    async fn read_chunk(
        &mut self,
        r: &mut TcpStream,
        cancel: CancellationToken,
    ) -> anyhow::Result<Option<RtmpMessage>> {
        // Basic header
        let b0 = read_u8_cancellable(r, &cancel).await?;
        let fmt = b0 >> 6;
        let csid = match b0 & 0x3F {
            0 => read_u8_cancellable(r, &cancel).await? as u32 + 64,
            1 => {
                let lo = read_u8_cancellable(r, &cancel).await? as u32;
                let hi = read_u8_cancellable(r, &cancel).await? as u32;
                hi * 256 + lo + 64
            }
            id => id as u32,
        };

        let chunk_size = self.chunk_size;
        let cs = self.streams.entry(csid).or_default();

        if fmt <= 2 && !cs.buf.is_empty() {
            cs.buf.clear();
        }
        let new_message = cs.buf.is_empty();

        // Message header
        let mut ts_field = 0;
        if fmt <= 2 {
            ts_field = read_u24_cancellable(r, &cancel).await?;
        }
        if fmt <= 1 {
            cs.msg_len = read_u24_cancellable(r, &cancel).await? as usize;
            cs.msg_type = read_u8_cancellable(r, &cancel).await?;
        }
        if fmt == 0 {
            cs.stream_id = read_u32_le_cancellable(r, &cancel).await?; // stream id — little-endian
        }
        if fmt <= 2 {
            cs.extended_ts = ts_field == 0xFF_FFFF;
        }

        let ts = if cs.extended_ts {
            read_u32_cancellable(r, &cancel).await?
        } else {
            ts_field
        };

        match fmt {
            0 => {
                cs.timestamp = ts;
                cs.ts_delta = 0;
            }
            1 | 2 => {
                cs.ts_delta = ts;
                cs.timestamp = cs.timestamp.wrapping_add(ts);
            }
            _ => {
                if new_message {
                    cs.timestamp = cs.timestamp.wrapping_add(cs.ts_delta);
                }
            }
        }

        // Payload
        if new_message {
            cs.buf.reserve(cs.msg_len);
        }
        let n = (cs.msg_len - cs.buf.len()).min(chunk_size);
        let start = cs.buf.len();
        cs.buf.resize(start + n, 0);
        read_exact_cancellable(r, &mut cs.buf[start..], &cancel).await?;

        let basic_len: u64 = match b0 & 0x3F {
            0 => 2,
            1 => 3,
            _ => 1,
        };
        let header_len: u64 = match fmt {
            0 => 11,
            1 => 7,
            2 => 3,
            _ => 0,
        };
        let ext_len: u64 = if cs.extended_ts { 4 } else { 0 };
        self.bytes_read += basic_len + header_len + ext_len + n as u64;

        if cs.buf.len() < cs.msg_len {
            return Ok(None);
        }

        Ok(Some(RtmpMessage {
            csid,
            timestamp: cs.timestamp,
            msg_type: cs.msg_type,
            stream_id: cs.stream_id,
            payload: cs.buf.split().freeze(),
        }))
    }
}

async fn read_exact_cancellable(
    r: &mut TcpStream,
    buf: &mut [u8],
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(anyhow!("RTMP: read cancelled")),
        result = timeout(RTMP_IO_TIMEOUT, r.read_exact(buf)) => match result {
            Ok(result) => {
                result?;
                Ok(())
            }
            Err(_) => Err(anyhow!("RTMP: read timed out after {RTMP_IO_TIMEOUT:?}")),
        }
    }
}

async fn read_u8_cancellable(r: &mut TcpStream, cancel: &CancellationToken) -> anyhow::Result<u8> {
    let mut b = [0u8; 1];
    read_exact_cancellable(r, &mut b, cancel).await?;
    Ok(b[0])
}

async fn read_u24_cancellable(
    r: &mut TcpStream,
    cancel: &CancellationToken,
) -> anyhow::Result<u32> {
    let mut b = [0u8; 3];
    read_exact_cancellable(r, &mut b, cancel).await?;
    Ok(u32::from_be_bytes([0, b[0], b[1], b[2]]))
}

async fn read_u32_cancellable(
    r: &mut TcpStream,
    cancel: &CancellationToken,
) -> anyhow::Result<u32> {
    let mut b = [0u8; 4];
    read_exact_cancellable(r, &mut b, cancel).await?;
    Ok(u32::from_be_bytes(b))
}

async fn read_u32_le_cancellable(
    r: &mut TcpStream,
    cancel: &CancellationToken,
) -> anyhow::Result<u32> {
    let mut b = [0u8; 4];
    read_exact_cancellable(r, &mut b, cancel).await?;
    Ok(u32::from_le_bytes(b))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum LimitType {
    Hard = 0,
    Soft = 1,
    Dynamic = 2,
}

impl TryFrom<u8> for LimitType {
    type Error = u8;

    fn try_from(v: u8) -> anyhow::Result<Self, u8> {
        Ok(match v {
            0 => Self::Hard,
            1 => Self::Soft,
            2 => Self::Dynamic,
            other => return Err(other),
        })
    }
}

#[derive(Debug, Default)]
struct PeerBandwidth {
    current: Option<(u32, LimitType)>,
}

impl PeerBandwidth {
    fn apply(&mut self, size: u32, limit: LimitType) -> Option<u32> {
        let new = match (limit, self.current) {
            (LimitType::Hard, _) => (size, LimitType::Hard),
            (LimitType::Soft, Some((cur, _))) if cur <= size => return None,
            (LimitType::Soft, _) => (size, LimitType::Soft),
            (LimitType::Dynamic, Some((_, LimitType::Hard))) => (size, LimitType::Hard),
            (LimitType::Dynamic, _) => return None,
        };
        let changed = self.current.map(|(cur, _)| cur) != Some(new.0);
        self.current = Some(new);
        changed.then_some(new.0)
    }
}

#[derive(Debug)]
pub(crate) struct MessageIO {
    pub(crate) socket: TcpStream,
    window_ack_size: u32,
    last_ack: u64,
    peer_bandwidth: PeerBandwidth,
    ack_size_sent: Option<u32>,

    chunk_reader: ChunkReader,
}

impl MessageIO {
    pub fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            window_ack_size: 0,
            last_ack: 0,
            peer_bandwidth: PeerBandwidth::default(),
            ack_size_sent: None,
            chunk_reader: ChunkReader::new(),
        }
    }

    pub(crate) async fn write_message(
        &mut self,
        csid: u8,
        msg_type: u8,
        stream_id: u32,
        payload: &[u8],
    ) -> anyhow::Result<()> {
        debug_assert!((2..64).contains(&csid));
        let len = payload.len();
        if len > 0xFF_FFFF {
            return Err(anyhow!("RTMP message too large: {} bytes", len));
        }

        let mut buf = Vec::with_capacity(12 + len + len / rtmp::DEFAULT_CHUNK_SIZE);
        // Basic header (fmt 0) + message header
        buf.push(csid & 0x3F);
        buf.extend(&[0, 0, 0]); // timestamp
        buf.extend(&(len as u32).to_be_bytes()[1..]); // 24-bit message length
        buf.push(msg_type);
        buf.extend(stream_id.to_le_bytes()); // message stream id is little-endian

        for (i, chunk) in payload.chunks(rtmp::DEFAULT_CHUNK_SIZE).enumerate() {
            if i > 0 {
                buf.push(0xC0 | (csid & 0x3F)); // fmt 3 continuation
            }
            buf.extend(chunk);
        }

        timeout(RTMP_IO_TIMEOUT, async {
            self.socket.write_all(&buf).await?;
            self.socket.flush().await
        })
        .await
        .map_err(|_| anyhow!("RTMP: write timed out after {RTMP_IO_TIMEOUT:?}"))??;

        Ok(())
    }

    pub(crate) async fn read_message(
        &mut self,
        cancel: CancellationToken,
    ) -> anyhow::Result<RtmpMessage> {
        loop {
            let msg = self
                .chunk_reader
                .read_message(&mut self.socket, cancel.clone())
                .await?;
            let bytes_received = self.chunk_reader.bytes_read;
            if self.window_ack_size > 0
                && bytes_received - self.last_ack >= self.window_ack_size as u64
            {
                // Sequence number — 32-bit, overflows in a circle
                let seq = (bytes_received as u32).to_be_bytes();
                self.write_message(
                    rtmp::CSID_CONTROL,
                    rtmp::MESSAGE_TYPE_ACKNOWLEDGEMENT,
                    0,
                    &seq,
                )
                .await?;
                self.last_ack = bytes_received;
            }

            let p = &msg.payload[..];
            match msg.msg_type {
                rtmp::MESSAGE_TYPE_ACKNOWLEDGEMENT => {}
                rtmp::MESSAGE_TYPE_USER_CONTROL => {
                    let event = p
                        .get(..2)
                        .map(|b| u16::from_be_bytes([b[0], b[1]]))
                        .ok_or_else(|| anyhow!("RTMP: user control message too short"))?;
                    match event {
                        rtmp::USER_CONTROL_PING_REQUEST => {
                            // Ping Response повертає той самий timestamp
                            let ts = p
                                .get(2..6)
                                .ok_or_else(|| anyhow!("RTMP: ping request too short"))?;
                            let mut resp = rtmp::USER_CONTROL_PING_RESPONSE.to_be_bytes().to_vec();
                            resp.extend_from_slice(ts);
                            self.write_message(
                                rtmp::CSID_CONTROL,
                                rtmp::MESSAGE_TYPE_USER_CONTROL,
                                0,
                                &resp,
                            )
                            .await?;
                        }
                        // 0 StreamBegin, 1 StreamEOF, 2 StreamDry, 4 StreamIsRecorded ...
                        _ => {}
                    }
                }
                rtmp::MESSAGE_TYPE_WINDOW_ACK_SIZE => {
                    self.window_ack_size = rtmp::be_u32(p)?;
                }
                rtmp::MESSAGE_TYPE_SET_PEER_BANDWIDTH => {
                    let size = rtmp::be_u32(p)?;
                    let raw_limit = *p
                        .get(4)
                        .ok_or_else(|| anyhow!("RTMP: set peer bandwidth too short"))?;
                    let limit = match LimitType::try_from(raw_limit) {
                        Ok(l) => l,
                        Err(t) => {
                            return Err(anyhow!(
                                "Unknown peer bandwidth limit type {}, ignored",
                                t
                            ));
                        }
                    };
                    if let Some(new_size) = self.peer_bandwidth.apply(size, limit) {
                        if self.ack_size_sent != Some(new_size) {
                            self.write_message(
                                rtmp::CSID_CONTROL,
                                rtmp::MESSAGE_TYPE_WINDOW_ACK_SIZE,
                                0,
                                &new_size.to_be_bytes(),
                            )
                            .await?;
                            self.ack_size_sent = Some(new_size);
                        }
                    }
                }
                rtmp::MESSAGE_TYPE_COMMAND_AMF0 => {
                    return Ok(msg);
                }
                rtmp::MESSAGE_TYPE_AUDIO => {
                    return Ok(msg);
                }
                rtmp::MESSAGE_TYPE_VIDEO => {
                    return Ok(msg);
                }
                _ => {}
            };
        }
    }
}
