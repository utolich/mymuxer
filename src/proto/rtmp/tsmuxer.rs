//! A small, dependency-free MPEG transport-stream muxer for RTMP/FLV media.
//!
//! An RTMP reader supplies timestamped H.264 access units and raw AAC access
//! units; [`TsMuxer`] produces 188-byte TS packets.  The crate deliberately
//! does not implement RTMP networking, handshake, or FLV parsing, so it can be
//! used with either a server or a pull client.

use std::fmt;

const TS_PACKET_SIZE: usize = 188;
const PAT_PID: u16 = 0;
const DEFAULT_PMT_PID: u16 = 0x1000;
const DEFAULT_VIDEO_PID: u16 = 0x0100;
const DEFAULT_AUDIO_PID: u16 = 0x0101;

/// Errors caused by malformed codec configuration or invalid muxer settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    NoStreams,
    DuplicatePid(u16),
    InvalidPid(u16),
    InvalidAvcConfiguration,
    InvalidNalLengthSize(u8),
    TruncatedAvccAccessUnit,
    InvalidAudioSpecificConfig,
    UnsupportedAacObjectType(u8),
    AacFrameTooLarge(usize),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoStreams => f.write_str("at least one elementary stream is required"),
            Self::DuplicatePid(pid) => write!(f, "PID {pid:#x} is used more than once"),
            Self::InvalidPid(pid) => write!(f, "PID {pid:#x} is outside the TS PID range"),
            Self::InvalidAvcConfiguration => f.write_str("invalid AVCDecoderConfigurationRecord"),
            Self::InvalidNalLengthSize(n) => write!(f, "invalid AVCC NAL length size {n}"),
            Self::TruncatedAvccAccessUnit => f.write_str("truncated AVCC access unit"),
            Self::InvalidAudioSpecificConfig => f.write_str("invalid AAC AudioSpecificConfig"),
            Self::UnsupportedAacObjectType(n) => write!(f, "unsupported AAC object type {n}"),
            Self::AacFrameTooLarge(n) => write!(f, "AAC frame size {n} exceeds ADTS limit"),
        }
    }
}

impl std::error::Error for Error {}

/// Parsed AVC decoder configuration carried by the RTMP AVC sequence header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvcDecoderConfig {
    /// Number of bytes used for an AVCC NAL-unit length prefix (1, 2, or 4).
    pub nal_length_size: u8,
    /// SPS NAL units, without start codes.
    pub sps: Vec<Vec<u8>>,
    /// PPS NAL units, without start codes.
    pub pps: Vec<Vec<u8>>,
}

/// Parse an ISO/IEC 14496-15 `AVCDecoderConfigurationRecord`.
pub fn parse_avc_decoder_configuration_record(data: &[u8]) -> Result<AvcDecoderConfig, Error> {
    if data.len() < 7 || data[0] != 1 {
        return Err(Error::InvalidAvcConfiguration);
    }
    let nal_length_size = (data[4] & 0x03) + 1;
    if nal_length_size == 3 {
        return Err(Error::InvalidNalLengthSize(nal_length_size));
    }
    let mut pos = 6;
    let sps_count = (data[5] & 0x1f) as usize;
    let mut sps = Vec::with_capacity(sps_count);
    for _ in 0..sps_count {
        let nal = read_length_prefixed(data, &mut pos).ok_or(Error::InvalidAvcConfiguration)?;
        sps.push(nal.to_vec());
    }
    let pps_count = *data.get(pos).ok_or(Error::InvalidAvcConfiguration)? as usize;
    pos += 1;
    let mut pps = Vec::with_capacity(pps_count);
    for _ in 0..pps_count {
        let nal = read_length_prefixed(data, &mut pos).ok_or(Error::InvalidAvcConfiguration)?;
        pps.push(nal.to_vec());
    }
    Ok(AvcDecoderConfig {
        nal_length_size,
        sps,
        pps,
    })
}

fn read_length_prefixed<'a>(data: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let len = u16::from_be_bytes([*data.get(*pos)?, *data.get(*pos + 1)?]) as usize;
    *pos += 2;
    let end = pos.checked_add(len)?;
    let value = data.get(*pos..end)?;
    *pos = end;
    Some(value)
}

/// Convert a length-prefixed AVCC access unit into Annex-B format.
pub fn avcc_to_annex_b(input: &[u8], nal_length_size: u8) -> Result<Vec<u8>, Error> {
    if !matches!(nal_length_size, 1 | 2 | 4) {
        return Err(Error::InvalidNalLengthSize(nal_length_size));
    }
    let mut result = Vec::with_capacity(input.len() + 16);
    let mut pos = 0;
    while pos < input.len() {
        let prefix = input
            .get(pos..pos + nal_length_size as usize)
            .ok_or(Error::TruncatedAvccAccessUnit)?;
        let mut len = 0usize;
        for &byte in prefix {
            len = (len << 8) | byte as usize;
        }
        pos += nal_length_size as usize;
        let nal = input
            .get(pos..pos + len)
            .ok_or(Error::TruncatedAvccAccessUnit)?;
        result.extend_from_slice(&[0, 0, 0, 1]);
        result.extend_from_slice(nal);
        pos += len;
    }
    Ok(result)
}

/// H.264 stream configuration.  Pass the AVC sequence header received in RTMP.
#[derive(Debug, Clone)]
pub struct H264Config {
    pub pid: u16,
    pub avc: AvcDecoderConfig,
    /// Emit SPS/PPS before every keyframe. This makes a fresh TS consumer able
    /// to decode immediately even when RTMP sent parameter sets separately.
    pub prepend_parameter_sets_on_keyframe: bool,
}

/// AAC stream configuration. `audio_specific_config` is the RTMP AAC sequence header.
#[derive(Debug, Clone)]
pub struct AacConfig {
    pub pid: u16,
    pub audio_specific_config: Vec<u8>,
}

/// Elementary streams and program identifiers used by a transport stream.
#[derive(Debug, Clone)]
pub struct TsMuxerConfig {
    pub program_number: u16,
    pub pmt_pid: u16,
    /// PAT/PMT cadence; 100--500 ms is a practical range for live output.
    pub table_interval_ms: u64,
    pub h264: Option<H264Config>,
    pub aac: Option<AacConfig>,
}

impl Default for TsMuxerConfig {
    fn default() -> Self {
        Self {
            program_number: 1,
            pmt_pid: DEFAULT_PMT_PID,
            table_interval_ms: 500,
            h264: None,
            aac: None,
        }
    }
}

impl TsMuxerConfig {
    pub fn with_h264(avc: AvcDecoderConfig) -> Self {
        Self {
            h264: Some(H264Config {
                pid: DEFAULT_VIDEO_PID,
                avc,
                prepend_parameter_sets_on_keyframe: true,
            }),
            ..Self::default()
        }
    }

    pub fn with_aac(audio_specific_config: Vec<u8>) -> Self {
        Self {
            aac: Some(AacConfig {
                pid: DEFAULT_AUDIO_PID,
                audio_specific_config,
            }),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct AacInfo {
    object_type: u8,
    sample_rate_index: u8,
    channel_config: u8,
}

fn parse_asc(data: &[u8]) -> Result<AacInfo, Error> {
    if data.len() < 2 {
        return Err(Error::InvalidAudioSpecificConfig);
    }
    let object_type = data[0] >> 3;
    let sample_rate_index = ((data[0] & 7) << 1) | (data[1] >> 7);
    let channel_config = (data[1] >> 3) & 0x0f;
    if !(1..=4).contains(&object_type) {
        return Err(Error::UnsupportedAacObjectType(object_type));
    }
    if sample_rate_index == 15 || channel_config == 0 || channel_config > 7 {
        return Err(Error::InvalidAudioSpecificConfig);
    }
    Ok(AacInfo {
        object_type,
        sample_rate_index,
        channel_config,
    })
}

/// Stateful MPEG-TS packetizer. Each write method returns complete 188-byte packets.
pub struct TsMuxer {
    config: TsMuxerConfig,
    aac_info: Option<AacInfo>,
    continuity: [u8; 8192],
    tables_emitted: bool,
    last_table_ms: u64,
}

impl TsMuxer {
    pub fn new(config: TsMuxerConfig) -> Result<Self, Error> {
        if config.h264.is_none() && config.aac.is_none() {
            return Err(Error::NoStreams);
        }
        validate_pid(config.pmt_pid)?;
        let mut used = vec![PAT_PID, config.pmt_pid];
        if let Some(video) = &config.h264 {
            validate_pid(video.pid)?;
            used.push(video.pid);
        }
        if let Some(audio) = &config.aac {
            validate_pid(audio.pid)?;
            used.push(audio.pid);
        }
        used.sort_unstable();
        if let Some(pair) = used.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(Error::DuplicatePid(pair[0]));
        }
        let aac_info = config
            .aac
            .as_ref()
            .map(|a| parse_asc(&a.audio_specific_config))
            .transpose()?;
        Ok(Self {
            config,
            aac_info,
            continuity: [0; 8192],
            tables_emitted: false,
            last_table_ms: 0,
        })
    }

    /// Mux one H.264 AVCC access unit. RTMP video timestamps are milliseconds.
    pub fn write_h264_avcc(
        &mut self,
        pts_ms: u64,
        dts_ms: u64,
        keyframe: bool,
        avcc: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let video = self.config.h264.as_ref().ok_or(Error::NoStreams)?;
        let annex_b = avcc_to_annex_b(avcc, video.avc.nal_length_size)?;
        self.write_h264_annex_b(pts_ms, dts_ms, keyframe, &annex_b)
    }

    /// Mux one H.264 Annex-B access unit. Timestamps are RTMP milliseconds.
    pub fn write_h264_annex_b(
        &mut self,
        pts_ms: u64,
        dts_ms: u64,
        keyframe: bool,
        annex_b: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let (video_pid, prepend_parameter_sets, parameter_sets) = {
            let video = self.config.h264.as_ref().ok_or(Error::NoStreams)?;
            let sets = video
                .avc
                .sps
                .iter()
                .chain(video.avc.pps.iter())
                .cloned()
                .collect::<Vec<_>>();
            (video.pid, video.prepend_parameter_sets_on_keyframe, sets)
        };
        let mut out = self.emit_tables(pts_ms);
        let mut payload = Vec::with_capacity(annex_b.len() + 64);
        if keyframe && prepend_parameter_sets {
            for nal in parameter_sets {
                payload.extend_from_slice(&[0, 0, 0, 1]);
                payload.extend_from_slice(&nal);
            }
        }
        payload.extend_from_slice(annex_b);
        let pes = make_pes(0xe0, &payload, pts_ms, dts_ms);
        self.packetize_pes(video_pid, &pes, Some(dts_ms.saturating_mul(90)), &mut out);
        Ok(out)
    }

    /// Mux one raw AAC access unit. It is wrapped in ADTS as required by MPEG-TS.
    pub fn write_aac_raw(&mut self, pts_ms: u64, raw_aac: &[u8]) -> Result<Vec<u8>, Error> {
        let audio_pid = self.config.aac.as_ref().ok_or(Error::NoStreams)?.pid;
        let info = self.aac_info.ok_or(Error::InvalidAudioSpecificConfig)?;
        let mut out = self.emit_tables(pts_ms);
        let mut payload = make_adts_header(info, raw_aac.len())?;
        payload.extend_from_slice(raw_aac);
        let pes = make_pes(0xc0, &payload, pts_ms, pts_ms);
        self.packetize_pes(audio_pid, &pes, None, &mut out);
        Ok(out)
    }

    fn emit_tables(&mut self, timestamp_ms: u64) -> Vec<u8> {
        if self.tables_emitted
            && timestamp_ms.saturating_sub(self.last_table_ms) < self.config.table_interval_ms
        {
            return Vec::new();
        }
        self.tables_emitted = true;
        self.last_table_ms = timestamp_ms;
        let mut out = Vec::with_capacity(TS_PACKET_SIZE * 2);
        self.packetize_psi(PAT_PID, &self.make_pat(), &mut out);
        self.packetize_psi(self.config.pmt_pid, &self.make_pmt(), &mut out);
        out
    }

    fn make_pat(&self) -> Vec<u8> {
        let mut section = vec![0x00, 0xb0, 0x0d];
        section.extend_from_slice(&self.config.program_number.to_be_bytes());
        section.extend_from_slice(&[0xc1, 0, 0]);
        section.extend_from_slice(&self.config.program_number.to_be_bytes());
        section.extend_from_slice(&(0xe000 | self.config.pmt_pid).to_be_bytes());
        append_crc(&mut section);
        section
    }

    fn make_pmt(&self) -> Vec<u8> {
        let pcr_pid = self
            .config
            .h264
            .as_ref()
            .map(|v| v.pid)
            .or_else(|| self.config.aac.as_ref().map(|a| a.pid))
            .expect("validated stream");
        let mut streams = Vec::new();
        if let Some(video) = &self.config.h264 {
            streams.extend_from_slice(&[
                0x1b,
                ((0xe000 | video.pid) >> 8) as u8,
                video.pid as u8,
                0xf0,
                0,
            ]);
        }
        if let Some(audio) = &self.config.aac {
            streams.extend_from_slice(&[
                0x0f,
                ((0xe000 | audio.pid) >> 8) as u8,
                audio.pid as u8,
                0xf0,
                0,
            ]);
        }
        let section_length = 9 + streams.len() + 4;
        let mut section = vec![
            0x02,
            0xb0 | ((section_length >> 8) as u8 & 0x0f),
            section_length as u8,
        ];
        section.extend_from_slice(&self.config.program_number.to_be_bytes());
        section.extend_from_slice(&[0xc1, 0, 0]);
        section.extend_from_slice(&(0xe000 | pcr_pid).to_be_bytes());
        section.extend_from_slice(&[0xf0, 0]);
        section.extend_from_slice(&streams);
        append_crc(&mut section);
        section
    }

    fn packetize_psi(&mut self, pid: u16, section: &[u8], out: &mut Vec<u8>) {
        let mut payload = Vec::with_capacity(section.len() + 1);
        payload.push(0); // pointer field
        payload.extend_from_slice(section);
        self.packetize(pid, &payload, true, None, out);
    }

    fn packetize_pes(&mut self, pid: u16, pes: &[u8], pcr: Option<u64>, out: &mut Vec<u8>) {
        self.packetize(pid, pes, true, pcr, out);
    }

    fn packetize(
        &mut self,
        pid: u16,
        payload: &[u8],
        payload_start: bool,
        pcr: Option<u64>,
        out: &mut Vec<u8>,
    ) {
        let mut pos = 0;
        let mut first = true;
        while pos < payload.len() {
            let remaining = payload.len() - pos;
            let add_pcr = first.then_some(pcr).flatten();
            let (afc, adaptation_len, take) = match add_pcr {
                Some(_) => {
                    let len = if remaining < 176 { 183 - remaining } else { 7 };
                    (3, len, remaining.min(183 - len))
                }
                None if remaining < 184 => {
                    let len = 183 - remaining;
                    (3, len, remaining)
                }
                None => (1, 0, 184),
            };
            let cc = self.continuity[pid as usize];
            self.continuity[pid as usize] = (cc + 1) & 0x0f;
            let mut packet = vec![0xff; TS_PACKET_SIZE];
            packet[0] = 0x47;
            packet[1] = ((payload_start && first) as u8) << 6 | ((pid >> 8) as u8 & 0x1f);
            packet[2] = pid as u8;
            packet[3] = (afc << 4) | cc;
            let payload_offset = if afc == 3 {
                packet[4] = adaptation_len as u8;
                if adaptation_len > 0 {
                    packet[5] = if add_pcr.is_some() { 0x10 } else { 0 };
                    if let Some(value) = add_pcr {
                        write_pcr(&mut packet[6..12], value);
                    }
                }
                5 + adaptation_len
            } else {
                4
            };
            packet[payload_offset..payload_offset + take]
                .copy_from_slice(&payload[pos..pos + take]);
            pos += take;
            out.extend_from_slice(&packet);
            first = false;
        }
    }
}

fn validate_pid(pid: u16) -> Result<(), Error> {
    if pid < 0x1fff {
        Ok(())
    } else {
        Err(Error::InvalidPid(pid))
    }
}

fn make_adts_header(info: AacInfo, payload_len: usize) -> Result<Vec<u8>, Error> {
    let frame_len = payload_len + 7;
    if frame_len > 0x1fff {
        return Err(Error::AacFrameTooLarge(frame_len));
    }
    let profile = info.object_type - 1;
    Ok(vec![
        0xff,
        0xf1,
        (profile << 6) | (info.sample_rate_index << 2) | (info.channel_config >> 2),
        ((info.channel_config & 3) << 6) | ((frame_len >> 11) as u8),
        (frame_len >> 3) as u8,
        ((frame_len as u8 & 7) << 5) | 0x1f,
        0xfc,
    ])
}

fn make_pes(stream_id: u8, payload: &[u8], pts_ms: u64, dts_ms: u64) -> Vec<u8> {
    let has_dts = pts_ms != dts_ms;
    let header_len = if has_dts { 10 } else { 5 };
    let length = if stream_id == 0xe0 {
        0
    } else {
        (3 + header_len + payload.len()).min(u16::MAX as usize) as u16
    };
    let mut pes = vec![0, 0, 1, stream_id];
    pes.extend_from_slice(&length.to_be_bytes());
    pes.push(0x80);
    pes.push(if has_dts { 0xc0 } else { 0x80 });
    pes.push(header_len as u8);
    write_pts(
        &mut pes,
        pts_ms.saturating_mul(90),
        if has_dts { 3 } else { 2 },
    );
    if has_dts {
        write_pts(&mut pes, dts_ms.saturating_mul(90), 1);
    }
    pes.extend_from_slice(payload);
    pes
}

fn write_pts(out: &mut Vec<u8>, value: u64, prefix: u8) {
    let value = value & ((1u64 << 33) - 1);
    out.push((prefix << 4) | (((value >> 30) as u8 & 7) << 1) | 1);
    out.push((value >> 22) as u8);
    out.push((((value >> 15) as u8 & 0x7f) << 1) | 1);
    out.push((value >> 7) as u8);
    out.push(((value as u8 & 0x7f) << 1) | 1);
}

fn write_pcr(out: &mut [u8], value_90khz: u64) {
    let base = value_90khz & ((1u64 << 33) - 1);
    out[0] = (base >> 25) as u8;
    out[1] = (base >> 17) as u8;
    out[2] = (base >> 9) as u8;
    out[3] = (base >> 1) as u8;
    out[4] = ((base as u8 & 1) << 7) | 0x7e;
    out[5] = 0;
}

fn append_crc(section: &mut Vec<u8>) {
    let mut crc = 0xffff_ffffu32;
    for &byte in section.iter() {
        crc ^= (byte as u32) << 24;
        for _ in 0..8 {
            crc = if crc & 0x8000_0000 != 0 {
                (crc << 1) ^ 0x04c1_1db7
            } else {
                crc << 1
            };
        }
    }
    section.extend_from_slice(&crc.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use crate::packet;
    use super::*;

    fn avc() -> AvcDecoderConfig {
        AvcDecoderConfig {
            nal_length_size: 4,
            sps: vec![vec![0x67, 0x42]],
            pps: vec![vec![0x68, 0xce]],
        }
    }

    #[test]
    fn avcc_is_converted_to_annex_b() {
        assert_eq!(
            avcc_to_annex_b(&[0, 0, 0, 2, 0x65, 0x88], 4).unwrap(),
            [0, 0, 0, 1, 0x65, 0x88]
        );
    }

    #[test]
    fn video_output_has_tables_pes_and_pcr() {
        let mut muxer = TsMuxer::new(TsMuxerConfig::with_h264(avc())).unwrap();
        let ts = muxer
            .write_h264_avcc(1_000, 960, true, &[0, 0, 0, 2, 0x65, 0x88])
            .unwrap();
        assert_eq!(ts.len() % TS_PACKET_SIZE, 0);
        assert_eq!(ts[0], 0x47);
        assert_eq!(ts[TS_PACKET_SIZE], 0x47);
        let pes = &ts[TS_PACKET_SIZE * 2..];
        assert_eq!(pes[0], 0x47);
        assert_eq!(pes[5] & 0x10, 0x10);

        let pcr_packets: Vec<&[u8]> = ts
            .chunks_exact(TS_PACKET_SIZE)
            .filter(|p| packet::pkt_is_pcr_present(p))
            .collect();
        assert_eq!(pcr_packets.len(), 1);
    }

    #[test]
    fn aac_is_adts_wrapped() {
        let mut muxer = TsMuxer::new(TsMuxerConfig::with_aac(vec![0x12, 0x10])).unwrap();
        let ts = muxer.write_aac_raw(0, &[1, 2, 3]).unwrap();
        assert_eq!(ts.len(), TS_PACKET_SIZE * 3);
        assert!(ts.windows(2).any(|w| w == [0xff, 0xf1]));
    }
}
