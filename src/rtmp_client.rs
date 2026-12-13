use crate::proto::rtmp;
use crate::proto::rtmp::message::{MessageIO, RtmpMessage};
use crate::proto::rtmp::tsmuxer;
use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use chrono::Utc;
use futures::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tokio_util::sync::CancellationToken;
use tracing::error;
use url::Url;

const RTMP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RTMP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const RTMP_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(PartialEq)]
enum RtmpCmd {
    New,
    Handshake,
    Connect,
    CreateStream,
    Play,
}

pub struct TsUnwrap {
    last: u32,
    hi: u64,
}

impl TsUnwrap {
    pub fn new() -> Self {
        Self { last: 0, hi: 0 }
    }

    pub fn feed(&mut self, t: u32) -> u64 {
        if t < self.last && self.last - t > 0x8000_0000 {
            self.hi += 1 << 32;
        }
        self.last = t;
        self.hi + t as u64
    }
}

pub struct RtmpClient {
    url: Url,
    host: String,
    port: u16,
    app: String,
    stream: String,
    tc_url: String,

    transaction_id: u32,
    stream_id: u32,

    progress: RtmpCmd,

    err_tx: mpsc::Sender<anyhow::Error>,
    pub(crate) err_rx: mpsc::Receiver<anyhow::Error>,
}

impl RtmpClient {
    pub fn new(url: &str) -> Result<Self> {
        let (err_tx, err_rx) = mpsc::channel::<anyhow::Error>(1);
        let url = Url::parse(url).map_err(|e| anyhow!("Failed to parse RTMP URL: {}", e))?;
        let host = url
            .host_str()
            .context("Failed to parse RTMP URL: host")?
            .to_string();
        let port = url.port().unwrap_or(1935);
        let mut path = url
            .path_segments()
            .context("Failed to parse RTMP URL: path")?;
        let app = path
            .next()
            .context("Failed to determine app name")?
            .to_string();
        let stream = path
            .next()
            .context("Failed to determine stream name")?
            .to_string();
        let tc_url = format!("rtmp://{}:{}/{}", host, port, app);

        Ok(Self {
            url,
            host,
            port,
            app,
            stream,
            tc_url,

            transaction_id: 0,
            stream_id: 0,

            progress: RtmpCmd::New,
            err_tx,
            err_rx,
        })
    }

    fn get_transaction_id(&mut self) -> f64 {
        self.transaction_id += 1;
        self.transaction_id as f64
    }

    fn init(&mut self) {
        self.transaction_id = 0;
        self.stream_id = 0;
        self.progress = RtmpCmd::New;
        (self.err_tx, self.err_rx) = mpsc::channel::<anyhow::Error>(1);
    }

    pub async fn get(
        &mut self,
        cancel: CancellationToken,
    ) -> Result<(mpsc::Receiver<Bytes>, JoinHandle<()>)> {
        if self.progress != RtmpCmd::New {
            self.init();
        }

        let (tx, rx) = mpsc::channel(32);

        let tcp_url = format!("{}:{}", self.host, self.port);

        let socket = timeout(RTMP_CONNECT_TIMEOUT, TcpStream::connect(&tcp_url))
            .await
            .map_err(|_| anyhow!("RTMP: connect timed out after {RTMP_CONNECT_TIMEOUT:?}"))??;
        let mut message_io = MessageIO::new(socket);
        let mut handler = StreamHandler::new(tx.clone());

        timeout(RTMP_HANDSHAKE_TIMEOUT, self.handshake(&mut message_io))
            .await
            .map_err(|_| anyhow!("RTMP: handshake timed out after {RTMP_HANDSHAKE_TIMEOUT:?}"))??;
        timeout(
            RTMP_COMMAND_TIMEOUT,
            self.connect(&mut message_io, &mut handler, cancel.clone()),
        )
        .await
        .map_err(|_| anyhow!("RTMP: connect command timed out after {RTMP_COMMAND_TIMEOUT:?}"))??;
        timeout(
            RTMP_COMMAND_TIMEOUT,
            self.create_stream(&mut message_io, &mut handler, cancel.clone()),
        )
        .await
        .map_err(|_| {
            anyhow!("RTMP: createStream command timed out after {RTMP_COMMAND_TIMEOUT:?}")
        })??;
        timeout(
            RTMP_COMMAND_TIMEOUT,
            self.play(&mut message_io, &mut handler, cancel.clone()),
        )
        .await
        .map_err(|_| anyhow!("RTMP: play command timed out after {RTMP_COMMAND_TIMEOUT:?}"))??;

        let err_tx = self.err_tx.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        send_error(err_tx, anyhow!("Cancelled")).await;
                        break
                    }
                    _ = tx.closed() => {
                        send_error(err_tx, anyhow!("Channel closed")).await;
                        break
                    }
                    r = message_io.read_message(cancel.clone()) => match r {
                        Ok(msg) => {
                            match msg.msg_type {
                                rtmp::MESSAGE_TYPE_AUDIO => {
                                    if let Err(e) = handler.on_audio(&msg) {
                                        send_error(err_tx, anyhow!("Audio handler error: {}", e)).await;
                                        break
                                    }
                                },
                                rtmp::MESSAGE_TYPE_VIDEO => {
                                    if let Err(e) = handler.on_video(&msg) {
                                        send_error(err_tx, anyhow!("Video handler error: {}", e)).await;
                                        break
                                    }
                                },
                                _ => {}
                            }
                        }
                        Err(e) => {
                            send_error(err_tx, anyhow!("Error reading from socket: {}", e)).await;
                            break
                        }
                    }
                }
            }
        });

        Ok((rx, handle))
    }

    pub async fn handshake(&mut self, message_io: &mut MessageIO) -> Result<()> {
        let mut c1 = [0u8; rtmp::HANDSHAKE_SIZE];
        let timestamp = Utc::now().timestamp_millis() as u32;
        c1[0..4].copy_from_slice(&timestamp.to_be_bytes());

        message_io
            .socket
            .write_all(&[rtmp::RTMP_PROTOCOL_VERSION])
            .await?;
        message_io.socket.write_all(&c1).await?;
        message_io.socket.flush().await?;

        let mut s0 = [0u8; 1];
        let mut s1 = [0u8; rtmp::HANDSHAKE_SIZE];
        let mut s2 = [0u8; rtmp::HANDSHAKE_SIZE];

        message_io.socket.read_exact(&mut s0).await?;
        message_io.socket.read_exact(&mut s1).await?;
        message_io.socket.read_exact(&mut s2).await?;

        if s0[0] != rtmp::RTMP_PROTOCOL_VERSION {
            return Err(anyhow!("Handshake failed: Invalid protocol version"));
        }

        message_io.socket.write_all(&s1).await?;
        message_io.socket.flush().await?;
        self.progress = RtmpCmd::Handshake;

        Ok(())
    }

    pub async fn connect(
        &mut self,
        message_io: &mut MessageIO,
        handler: &mut StreamHandler,
        cancel: CancellationToken,
    ) -> Result<()> {
        let transaction_id = self.get_transaction_id();

        let payload = [
            rtmp::amf0_string("connect"),
            rtmp::amf0_number(transaction_id),
            rtmp::amf0_object(&[
                ("app", rtmp::amf0_string(&self.app)),
                ("type", rtmp::amf0_string("nonprivate")),
                (
                    "flashVer",
                    rtmp::amf0_string("FMLE/3.0 (compatible; mymuxer)"),
                ),
                ("tcUrl", rtmp::amf0_string(&self.tc_url)),
            ]),
        ]
        .concat();

        message_io
            .write_message(
                rtmp::CSID_COMMAND,
                rtmp::MESSAGE_TYPE_COMMAND_AMF0,
                0,
                &payload,
            )
            .await?;
        self.progress = RtmpCmd::Connect;
        self.read_message(transaction_id, message_io, handler, cancel)
            .await?;

        Ok(())
    }

    pub async fn create_stream(
        &mut self,
        message_io: &mut MessageIO,
        handler: &mut StreamHandler,
        cancel: CancellationToken,
    ) -> Result<()> {
        let transaction_id = self.get_transaction_id();

        let payload = [
            rtmp::amf0_string("createStream"),
            rtmp::amf0_number(transaction_id),
            rtmp::amf0_null(),
        ]
        .concat();

        message_io
            .write_message(
                rtmp::CSID_COMMAND,
                rtmp::MESSAGE_TYPE_COMMAND_AMF0,
                0,
                &payload,
            )
            .await?;
        self.progress = RtmpCmd::CreateStream;
        self.read_message(transaction_id, message_io, handler, cancel)
            .await?;

        Ok(())
    }

    pub async fn play(
        &mut self,
        message_io: &mut MessageIO,
        handler: &mut StreamHandler,
        cancel: CancellationToken,
    ) -> Result<()> {
        let transaction_id = 0.0;

        let payload = [
            rtmp::amf0_string("play"),
            rtmp::amf0_number(transaction_id),
            rtmp::amf0_null(),
            rtmp::amf0_string(&self.stream),
        ]
        .concat();

        message_io
            .write_message(
                rtmp::CSID_COMMAND,
                rtmp::MESSAGE_TYPE_COMMAND_AMF0,
                self.stream_id,
                &payload,
            )
            .await?;
        self.progress = RtmpCmd::Play;
        self.read_message(transaction_id, message_io, handler, cancel)
            .await?;

        Ok(())
    }

    async fn read_message(
        &mut self,
        transaction_id: f64,
        message_io: &mut MessageIO,
        handler: &mut StreamHandler,
        cancel: CancellationToken,
    ) -> Result<()> {
        loop {
            let msg = message_io.read_message(cancel.clone()).await?;
            match msg.msg_type {
                rtmp::MESSAGE_TYPE_COMMAND_AMF0 => {
                    match self.progress {
                        RtmpCmd::Connect => {
                            if self.afm0_connect(msg, transaction_id).await? {
                                break;
                            }
                        }
                        RtmpCmd::CreateStream => {
                            if self.afm0_create_stream(msg, transaction_id).await? {
                                break;
                            }
                        }
                        RtmpCmd::Play => {
                            if self.afm0_play(msg, transaction_id).await? {
                                break;
                            }
                        }
                        _ => {}
                    };
                }
                rtmp::MESSAGE_TYPE_AUDIO => handler.on_audio(&msg)?,
                rtmp::MESSAGE_TYPE_VIDEO => handler.on_video(&msg)?,
                _ => {}
            }
        }

        Ok(())
    }

    async fn afm0_connect(
        &mut self,
        msg: RtmpMessage,
        pending_transaction_id: f64,
    ) -> Result<bool> {
        let p = &msg.payload[..];
        if msg.stream_id != self.stream_id {
            return Err(anyhow!(
                "RTMP: command received on unexpected stream ID {}",
                msg.stream_id
            ));
        }
        let (name, rest) =
            rtmp::amf0_read_string(p).ok_or_else(|| anyhow!("RTMP: invalid AMF0 command"))?;
        let (transaction_id, rest) = rtmp::amf0_read_number(rest)
            .ok_or_else(|| anyhow!("RTMP: AMF0 command is missing a valid transaction ID"))?;
        let info = rtmp::amf0_skip(rest).unwrap_or(&[]);
        let code = rtmp::amf0_object_get_str(info, "code");
        let description = rtmp::amf0_object_get_str(info, "description");
        match name {
            "_result" if transaction_id == pending_transaction_id => match code.as_deref() {
                Some("NetConnection.Connect.Success") => {}
                other => {
                    return Err(anyhow!(
                        "RTMP: connect failed: {} ({})",
                        other.unwrap_or("no code"),
                        description.as_deref().unwrap_or("")
                    ));
                }
            },
            "_error" => {
                return Err(anyhow!(
                    "RTMP: server rejected command 'connect' (transaction {}): {} ({})",
                    transaction_id,
                    code.as_deref().unwrap_or("no code"),
                    description.as_deref().unwrap_or("")
                ));
            }
            _ => return Ok(false),
        }

        Ok(true)
    }

    async fn afm0_create_stream(
        &mut self,
        msg: RtmpMessage,
        pending_transaction_id: f64,
    ) -> Result<bool> {
        let p = &msg.payload[..];
        if msg.stream_id != self.stream_id {
            return Err(anyhow!(
                "RTMP: command received on unexpected stream ID {}",
                msg.stream_id
            ));
        }
        let (name, rest) =
            rtmp::amf0_read_string(p).ok_or_else(|| anyhow!("RTMP: invalid AMF0 command"))?;
        let (transaction_id, rest) = rtmp::amf0_read_number(rest)
            .ok_or_else(|| anyhow!("RTMP: AMF0 command is missing a valid transaction ID"))?;
        let info = rtmp::amf0_skip(rest).unwrap_or(&[]);
        match name {
            "_result" if transaction_id == pending_transaction_id => {
                let (stream_id, _) = rtmp::amf0_read_number(info).ok_or_else(|| {
                    anyhow!("RTMP: AMF0 command is missing a valid transaction ID")
                })?;
                self.stream_id = stream_id as u32;
            }
            "_error" => {
                let code = rtmp::amf0_object_get_str(info, "code");
                let description = rtmp::amf0_object_get_str(info, "description");
                return Err(anyhow!(
                    "RTMP: server rejected command 'createStream' (transaction {}): {} ({})",
                    transaction_id,
                    code.as_deref().unwrap_or("no code"),
                    description.as_deref().unwrap_or("")
                ));
            }
            _ => return Ok(false),
        }

        Ok(true)
    }

    async fn afm0_play(&mut self, msg: RtmpMessage, pending_transaction_id: f64) -> Result<bool> {
        let p = &msg.payload[..];
        if msg.stream_id != self.stream_id {
            return Err(anyhow!(
                "RTMP: command received on unexpected stream ID {}",
                msg.stream_id
            ));
        }
        let (name, rest) =
            rtmp::amf0_read_string(p).ok_or_else(|| anyhow!("RTMP: invalid AMF0 command"))?;
        let (transaction_id, rest) = rtmp::amf0_read_number(rest)
            .ok_or_else(|| anyhow!("RTMP: AMF0 command is missing a valid transaction ID"))?;
        let info = rtmp::amf0_skip(rest).unwrap_or(&[]);
        let level = rtmp::amf0_object_get_str(info, "level");
        let code = rtmp::amf0_object_get_str(info, "code");
        let description = rtmp::amf0_object_get_str(info, "description");
        match name {
            "onStatus" if transaction_id == pending_transaction_id => {
                match (level.as_deref(), code.as_deref()) {
                    (Some("error"), Some(_)) => {
                        return Err(anyhow!(
                            "RTMP: server rejected command 'play' (transaction {}): {} ({})",
                            transaction_id,
                            code.as_deref().unwrap_or("no code"),
                            description.as_deref().unwrap_or("")
                        ));
                    }
                    (Some(_), Some(code)) => {
                        if code == "NetStream.Play.Start" || code == "NetStream.Play.Reset" {
                            return Ok(true);
                        }

                        if code == "NetStream.Play.Failed"
                            || code == "NetStream.Play.StreamNotFound"
                        {
                            return Err(anyhow!(
                                "RTMP: server rejected command 'play' (transaction {}): {} ({})",
                                transaction_id,
                                code,
                                description.as_deref().unwrap_or("")
                            ));
                        }
                    }
                    _ => {}
                }
            }
            _ => return Ok(false),
        }

        Ok(true)
    }
}

struct StreamHandler {
    tx: mpsc::Sender<Bytes>,
    avc: Option<tsmuxer::AvcDecoderConfig>,
    asc: Option<Vec<u8>>,
    muxer: Option<tsmuxer::TsMuxer>,
    vts: TsUnwrap,
    ats: TsUnwrap,
    got_key: bool,
}

impl StreamHandler {
    fn new(tx: mpsc::Sender<Bytes>) -> Self {
        Self {
            tx,
            avc: None,
            asc: None,
            muxer: None,
            vts: TsUnwrap::new(),
            ats: TsUnwrap::new(),
            got_key: false,
        }
    }

    fn on_video(&mut self, msg: &RtmpMessage) -> Result<()> {
        let Some((fcc, v)) = rtmp::parse_video(&msg.payload) else {
            return Ok(());
        };
        if fcc != *b"avc1" {
            return Ok(());
        } // HEVC/AV1 not support yet

        match v {
            rtmp::Vid::Config(c) => {
                self.avc = Some(rtmp::tsmuxer::parse_avc_decoder_configuration_record(&c)?);
                self.try_create_muxer();
            }
            rtmp::Vid::Frame { key, cts, data } => {
                let Some(mx) = self.muxer.as_mut() else {
                    return Ok(());
                };
                if !self.got_key && !key {
                    return Ok(());
                }
                self.got_key = true;

                let dts = self.vts.feed(msg.timestamp);
                let pts = (dts as i64 + cts as i64).max(0) as u64;
                let ts = mx.write_h264_avcc(pts, dts, key, &data)?;
                self.send(ts)?;
            }
            rtmp::Vid::End => {}
        }
        Ok(())
    }

    fn on_audio(&mut self, msg: &RtmpMessage) -> Result<()> {
        match rtmp::parse_audio(&msg.payload) {
            Some(rtmp::Aud::Asc(a)) => {
                self.asc = Some(a.to_vec());
                self.try_create_muxer();
            }
            Some(rtmp::Aud::Raw(raw)) => {
                let Some(mx) = self.muxer.as_mut() else {
                    return Ok(());
                };
                if !self.got_key {
                    return Ok(());
                }
                let pts = self.ats.feed(msg.timestamp);
                let ts = mx.write_aac_raw(pts, &raw)?;
                self.send(ts)?;
            }
            None => {}
        }
        Ok(())
    }

    fn send(&self, ts: Vec<u8>) -> Result<()> {
        match self.tx.try_send(Bytes::from(ts)) {
            Err(TrySendError::Closed(e)) => return Err(anyhow!("RTMP: channel closed")),
            Err(TrySendError::Full(e)) => {}
            _ => {}
        };
        Ok(())
    }

    fn try_create_muxer(&mut self) {
        if self.muxer.is_some() {
            return;
        }

        let (Some(avc), Some(asc)) = (&self.avc, &self.asc) else {
            return;
        };
        let mut cfg = tsmuxer::TsMuxerConfig::with_h264(avc.clone());
        cfg.aac = Some(tsmuxer::AacConfig {
            pid: 0x0101,
            audio_specific_config: asc.clone(),
        });
        self.muxer = tsmuxer::TsMuxer::new(cfg).ok();
    }
}

async fn send_error(err_tx: mpsc::Sender<anyhow::Error>, err: anyhow::Error) {
    let err_msg = format!("'{:?}'", err);
    match err_tx.try_send(err) {
        Err(TrySendError::Closed(e)) => error!("RTMP: sending error {} failed: {:?}", err_msg, e),
        Err(TrySendError::Full(e)) => {}
        _ => {}
    };
}
