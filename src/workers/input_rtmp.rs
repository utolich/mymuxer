use crate::rtmp_client::RtmpClient;
use crate::workers::{Helper, InputStats, send_broadcast_chunks};
use crate::{config, misc};
use anyhow::Result;
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

const INPUT_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn remote(
    tx: broadcast::Sender<Bytes>,
    config: config::Stream,
    cancel: CancellationToken,
    mut helper: Helper,
    stats: Arc<InputStats>,
) -> Result<()> {
    let url = &config.remote_url;
    let worker_id = &config.id;
    helper.set_namespace(&format!("Input rtmp #{}", worker_id));
    helper.log_play(&format!("Input rtmp {} running", url));

    let mut timer_stats = tokio::time::interval(Duration::from_secs(1));
    timer_stats.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let mut sent_bytes: usize = 0;

    let mut err_count = 0;
    let err_timer_duration: i32 = 3;
    let err_count_per_min = 60_i32.saturating_div(err_timer_duration);

    let mut client = RtmpClient::new(url)?;

    let mut dirty = false;

    'send: loop {
        let response = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                helper.log_pause("Input rtmp stopped");
                break 'send;
            },
            res = client.get(cancel.clone()) => res
        };

        match response {
            Ok((mut receiver, client_handle)) => {
                let mut last_chunk_at = Instant::now();
                let input_timeout = sleep(INPUT_TIMEOUT);
                tokio::pin!(input_timeout);

                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            helper.log_pause("Input rtmp stopped");
                            match misc::wait_and_abort(client_handle).await {
                                Ok(true) => helper.log("Input RTMP stopped"),
                                Ok(false) => helper.log("Input RTMP did not stop within timeout, aborting"),
                                Err(e) => helper.log(&format!("Input RTMP error: {}", e)),
                            }
                            break 'send;
                        },
                        e = client.err_rx.recv() => {
                            dirty = true;
                            helper.mark_dirty(&format!("Rtmp client error: {:?}", e));
                            match misc::wait_and_abort(client_handle).await {
                                Ok(true) => helper.log("Rtmp play process stopped"),
                                Ok(false) => helper.log("Rtmp play process did not stop within timeout, aborting"),
                                Err(e) => helper.log(&format!("Rtmp play process error: {}", e)),
                            }
                            break;
                        },
                        res = receiver.recv() => {
                            match res {
                                Some(chunk) => {
                                    last_chunk_at = Instant::now();
                                    input_timeout.as_mut().reset(last_chunk_at + INPUT_TIMEOUT);
                                    sent_bytes += chunk.len();
                                    send_broadcast_chunks(&tx, chunk)?;
                                    if dirty {
                                        dirty = false;
                                        helper.cmd_unmark_dirty_now()
                                    }
                                },
                                None => {
                                    let msg = "Rtmp client stopped";
                                    dirty = true;
                                    helper.mark_dirty(msg);
                                    match misc::wait_and_abort(client_handle).await {
                                        Ok(true) => helper.log("Rtmp play process stopped"),
                                        Ok(false) => helper.log("Rtmp play process did not stop within timeout, aborting"),
                                        Err(e) => helper.log(&format!("Rtmp play process error: {}", e)),
                                    }
                                    break;
                                }
                            };
                        },
                        _ = &mut input_timeout => {
                            dirty = true;
                            let idle_ms = Instant::now().duration_since(last_chunk_at).as_millis();
                            helper.mark_dirty(&format!(
                                "Input timeout: no MPEG-TS data for {} ms, reconnecting",
                                idle_ms
                            ));
                            match misc::wait_and_abort(client_handle).await {
                                Ok(true) => helper.log("Rtmp play process did not stop within timeout, aborting"),
                                Ok(false) => helper.log("Rtmp play process stopped"),
                                Err(e) => helper.log(&format!("Rtmp play process error: {}", e)),
                            }
                            break;
                        },
                        _ = timer_stats.tick() => {
                            let bitrate: u64 = (sent_bytes * 8) as u64;
                            stats.update_bitrate(bitrate);
                            sent_bytes = 0;
                        }
                    }
                }
            }
            Err(e) => {
                dirty = true;
                helper.mark_dirty(&format!("Failed to send rtmp request: {:?}", e));
                if err_count >= err_count_per_min {
                    helper.log(&format!("Error occurred {} times per 1 min", err_count));
                    err_count = 0;
                }
                err_count += 1;
            }
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                helper.log_pause("Input rtmp stopped");
                break 'send;
            },
            _ = sleep(Duration::from_secs(3)) => {}
        }
    }

    Ok(())
}
