use anyhow::{anyhow, Error, Result};
use bytes::{Bytes, BytesMut};
use m3u8_rs::Playlist;
use reqwest::Client;
use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use tokio::sync::{mpsc, RwLock};
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::error;
use url::Url;
use crate::misc;

const MAX_SEGMENTS_COUNT: usize = 50;
const CONNECTIONS_TIMEOUT_SEC: u64 = 3;
const FETCH_PLAYLIST_TIMEOUT_SEC: u64 = 3;
const FETCH_SEGMENT_TIMEOUT_SEC: u64 = 5;
const FETCH_SEGMENT_TIME_SEC: u64 = 5;
const MAX_ERROR_COUNT: usize = 3;
const SEGMENT_QUEUE_CAPACITY: usize = 3;

pub struct ChunkQueue {
    queue: VecDeque<u64>,
    capacity: usize,
}

impl ChunkQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    pub fn push(&mut self, item: String) {
        if self.queue.len() >= self.capacity {
            self.queue.pop_back();
        }
        let hash = self.calculate_hash(&item);
        self.queue.push_front(hash);
    }

    pub fn contains(&self, item: &str) -> bool {
        let hash = self.calculate_hash(&item);
        self.queue.iter().any(|&x| x == hash)
    }

    fn calculate_hash(&self, item: &str) -> u64 {
        let mut hasher = DefaultHasher::new();
        item.hash(&mut hasher);
        hasher.finish()
    }
}

pub struct HlsClient {
    http_client: Client,
    master_url: Url,
    media_playlist_url: Option<Url>,
    bitrate: u64,
    segments_count: usize,
}

impl HlsClient {
    pub fn new(url: &str) -> Result<Self> {
        let master_url = Url::parse(url).map_err(|e| anyhow!(e.to_string()))?;
        let http_client = Client::builder()
            .redirect(reqwest::redirect::Policy::limited(5))
            .connect_timeout(Duration::from_secs(CONNECTIONS_TIMEOUT_SEC))
            .user_agent("mymuxer")
            .build()?;
        Ok(Self {
            http_client,
            master_url,
            media_playlist_url: None,
            bitrate: 0,
            segments_count: 0,
        })
    }

    pub async fn get(
        &self,
        cancel: CancellationToken,
    ) -> Result<(mpsc::Receiver<Bytes>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(32);
        let mut downloaded_chunks = ChunkQueue::new(MAX_SEGMENTS_COUNT);
        let http_client = self.http_client.clone();
        let (chunks_tx, mut chunks_rx) = mpsc::channel(SEGMENT_QUEUE_CAPACITY);
        let cancel_out = cancel.clone();
        tokio::spawn(async move {
            loop {
                let Some((duration, mut chunk)): Option<(f32, BytesMut)> = chunks_rx.recv().await else {
                    break;
                };

                let time_ns: u64 = (1_000_000_000.00 * duration as f64 * 1316.00f64 / chunk.len() as f64) as u64; // nanoseconds
                let mut timer = tokio::time::interval(Duration::from_nanos(time_ns));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel_out.cancelled() => return Err(anyhow!("Cancelled")),
                        _ = tx.closed() => return Err(anyhow!("Channel closed")),
                        _ = timer.tick() => {
                            if chunk.is_empty() {
                                break;
                            }
                            let data_len = chunk.len().min(1316);
                            let data = chunk.split_to(data_len).freeze();
                            match tx.try_send(data) {
                                Err(TrySendError::Closed(e)) => return Err(anyhow!("Send error: channel closed")),
                                Err(TrySendError::Full(e)) => {},
                                _ => {}
                            };
                        }
                    }
                }
            }
            Ok(())
        });

        let master_url = self.master_url.clone();
        let handle = tokio::spawn(async move {
            let body = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                r = fetch_url(&http_client, &master_url) => match r {
                    Ok(text) => text,
                    _ => return
                },
            };

            let media_playlist_url = match m3u8_rs::parse_playlist_res(body.as_bytes()) {
                Ok(Playlist::MasterPlaylist(master)) => {
                    if let Some(best_variant) = master.variants.iter().max_by_key(|v| v.bandwidth) {
                        match master_url.join(&best_variant.uri) {
                            Ok(u) => u,
                            Err(_) => return,
                        }
                    } else {
                        return;
                    }
                }
                Ok(Playlist::MediaPlaylist(_)) => master_url,
                Err(_) => return,
            };

            let mut is_first_fetch = true;
            let mut error_count = 0;
            let mut error_segment_count = 0;
            'segments: loop {
                let playlist_text = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    r = fetch_url(&http_client, &media_playlist_url) => match r {
                        Ok(text) if !text.is_empty() => text,
                        _ if misc::wait_interval(&cancel, 2.0).await.is_err() && error_count > MAX_ERROR_COUNT => {
                            return;
                        },
                        _ => {
                            error_count += 1;
                            continue 'segments;
                        }
                    }
                };

                let (mut segments_uris, target_duration): (Vec<(String, f32)>, f32) = {
                    match m3u8_rs::parse_playlist_res(playlist_text.as_bytes()) {
                        Ok(Playlist::MediaPlaylist(media)) => {
                            let uris: Vec<(String, f32)> = media
                                .segments
                                .iter()
                                .map(|s| (s.uri.clone(), s.duration))
                                .collect();
                            (uris, media.target_duration as f32)
                        }
                        _ if misc::wait_interval(&cancel, 2.0).await.is_err()
                            && error_count > MAX_ERROR_COUNT =>
                        {
                            return;
                        }
                        _ => {
                            error_count += 1;
                            continue 'segments;
                        }
                    }
                };

                if is_first_fetch {
                    if segments_uris.len() > SEGMENT_QUEUE_CAPACITY {
                        let drain_start = segments_uris.len() - SEGMENT_QUEUE_CAPACITY;
                        let skipped_chunks: Vec<(String, f32)> =
                            segments_uris.drain(0..drain_start).collect();
                        for (skipped_uri, _chunk_duration) in skipped_chunks {
                            downloaded_chunks.push(skipped_uri);
                        }
                    }
                    is_first_fetch = false;
                }

                let mut is_timeout_next_segment = true;

                for (chunk_uri, chunk_duration) in segments_uris {
                    if downloaded_chunks.contains(&chunk_uri) {
                        continue;
                    }

                    let absolute_chunk_url = match media_playlist_url.join(&chunk_uri) {
                        Ok(u) => u,
                        Err(_) => {
                            downloaded_chunks.push(chunk_uri);
                            continue
                        },
                    };

                    downloaded_chunks.push(chunk_uri);

                    let response = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        r = timeout(Duration::from_secs(FETCH_SEGMENT_TIMEOUT_SEC), http_client.get(absolute_chunk_url).send()) => match r {
                            Ok(Ok(response)) if response.status().is_success() => response,
                            _ if misc::wait_interval(&cancel, 2.0).await.is_err() && error_count > MAX_ERROR_COUNT => {
                                return;
                            },
                            _ => {
                                error_count += 1;
                                continue 'segments;
                            }
                        }
                    };

                    let content_length = response.content_length().unwrap_or(0) as usize;
                    if content_length == 0 {
                        continue;
                    }
                    let mut chunk_data = BytesMut::with_capacity(content_length);

                    match timeout(Duration::from_secs(FETCH_SEGMENT_TIME_SEC), async {
                        let mut stream = response.bytes_stream();
                        while let Some(Ok(bytes)) = stream.next().await {
                            if cancel.is_cancelled() {
                                return Err(());
                            }
                            chunk_data.extend_from_slice(&bytes);
                            if chunk_data.len() >= content_length {
                                return Ok(());
                            }
                        }
                        Err::<(), ()>(())
                    })
                    .await
                    {
                        Ok(Ok(_)) => {
                            if !chunk_data.is_empty() {
                                tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => return,
                                    r = chunks_tx.send((chunk_duration, chunk_data)) => match r {
                                        Err(_) => break 'segments,
                                        _ => {}
                                    },
                                }
                                error_segment_count = 0;

                                let sleep_secs = if SEGMENT_QUEUE_CAPACITY - chunks_tx.capacity() > 1 {
                                    chunk_duration
                                } else {
                                    chunk_duration / 2.0
                                };

                                if misc::wait_interval(&cancel, sleep_secs).await.is_err() {
                                    return;
                                }
                                is_timeout_next_segment = false;
                            }
                        }
                        _ => {
                            error_segment_count += 1;
                            continue 'segments;
                        }
                    };
                }

                if is_timeout_next_segment {
                    let refresh_interval = if target_duration > 0.0 {
                        target_duration / 2.0
                    } else {
                        2.0
                    };
                    if misc::wait_interval(&cancel, refresh_interval).await.is_err() {
                        return;
                    }
                }
            }
        });

        Ok((rx, handle))
    }
}

async fn fetch_url(http_client: &Client, url: &Url) -> Result<String> {
    let response = timeout(
        Duration::from_secs(FETCH_PLAYLIST_TIMEOUT_SEC),
        http_client.get(url.clone()).send(),
    )
    .await??;
    let text = response.text().await?;

    Ok(text)
}