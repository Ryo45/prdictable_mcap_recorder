use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use serde::Serialize;

use super::codec;
use super::config::{BackendConfig, SourceConfig};
use super::source::SourceBackend;
use super::transform::Pipeline;
use crate::metrics::ns;
use crate::v2::{
    adapter::{Frame, FrameId, Payload, PublishTime},
    integrity::{Layer, Ledger, Reason, Span},
    layout::MESSAGE_HEADER_BYTES,
    metrics::{Progress, SourceProgress},
    pool::Pool,
    queue::{Job, Queue},
};

#[derive(Default, Serialize)]
pub(super) struct ReceiveReport {
    kernel_drops_observed: Option<u64>,
    pub(super) receive_error: Option<String>,
}

pub(super) struct Ingress<'a> {
    pub(super) queue: &'a Queue,
    pub(super) progress: &'a Progress,
    pub(super) output_limit_reached: &'a AtomicBool,
    pub(super) remaining_wire_bytes: &'a AtomicU64,
    pub(super) start: Instant,
    pub(super) stop_at_elapsed: Duration,
    pub(super) epoch: u64,
}

impl Ingress<'_> {
    pub(super) fn run_source(
        &self,
        mut backend: Box<dyn SourceBackend>,
        source: &SourceConfig,
        stream: usize,
        pool: &Pool,
        progress: &SourceProgress,
        mut ledger: Ledger<'_>,
    ) -> ReceiveReport {
        let mut report = ReceiveReport::default();
        let mut scratch = vec![0; source.max_payload_bytes];
        let mut transform = match Pipeline::new(source.transform) {
            Ok(value) => value,
            Err(error) => {
                report.receive_error = Some(error.to_string());
                return report;
            }
        };
        let mut previous_drops = 0_u32;
        let mut sequence = 0_u64;
        while self.start.elapsed() < self.stop_at_elapsed
            && !self.output_limit_reached.load(Relaxed)
            && !self.progress.stopped()
            && !crate::stop::REQUESTED.load(Relaxed)
        {
            let receipt = match backend.receive(&mut scratch) {
                Ok(Some(value)) => value,
                Ok(None) => {
                    let mut descriptor = libc::pollfd {
                        fd: backend.descriptor(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // poll does not take ownership of the descriptor.
                    unsafe { libc::poll(&mut descriptor, 1, 10) };
                    continue;
                }
                Err(error) => {
                    report.receive_error = Some(format!("{error:#}"));
                    break;
                }
            };
            let now = ns(self.start.elapsed());
            if let Some(drops) = receipt.drops {
                *report.kernel_drops_observed.get_or_insert(0) +=
                    u64::from(drops.wrapping_sub(previous_drops));
                previous_drops = drops;
            }
            if sequence > u64::from(u32::MAX) {
                report.receive_error = Some("MCAP sequence space exhausted".into());
                break;
            }
            let id = FrameId {
                source: stream as u16,
                session_epoch: self.epoch,
                sequence,
            };
            sequence += 1;
            progress.generated.fetch_add(1, Relaxed);
            if receipt.truncated {
                ledger.loss(
                    Span::frame(id),
                    now,
                    Layer::Source,
                    if matches!(source.backend, BackendConfig::Udp { .. }) {
                        Reason::DatagramTruncated
                    } else {
                        Reason::SourcePayloadTooLarge
                    },
                    false,
                );
                continue;
            }
            let Some((mut lease, _)) = pool.acquire(now) else {
                ledger.loss(
                    Span::frame(id),
                    now,
                    Layer::Acquisition,
                    Reason::DmaPoolExhausted,
                    false,
                );
                continue;
            };
            let record = codec::Record {
                metadata: receipt.metadata,
                payload: &scratch[..receipt.length],
            };
            let output = lease.bytes_mut();
            let capacity = output.len();
            let encoded =
                codec::write_envelope(&record, source.transform, output).and_then(|body| {
                    let header_len = capacity - body.len();
                    Ok(header_len + transform.apply(record.payload, body)?)
                });
            let size = match encoded {
                Ok(size) => size,
                Err(_) => {
                    ledger.loss(
                        Span::frame(id),
                        now,
                        Layer::Source,
                        Reason::TransformFailure,
                        false,
                    );
                    continue;
                }
            };
            let wire = (size + MESSAGE_HEADER_BYTES) as u64;
            if self
                .remaining_wire_bytes
                .fetch_update(Relaxed, Relaxed, |remaining| remaining.checked_sub(wire))
                .is_err()
            {
                ledger.loss(
                    Span::frame(id),
                    now,
                    Layer::Source,
                    Reason::OutputLimit,
                    false,
                );
                self.output_limit_reached.store(true, Relaxed);
                break;
            }
            if self.queue.push(Job {
                frame: Frame {
                    id,
                    publish_time: receipt
                        .source_unix_ns
                        .map_or(PublishTime::SinceSessionStart(now), PublishTime::UnixNs),
                    captured_ns: now,
                    queued_ns: ns(self.start.elapsed()),
                    payload: Payload::Owned(lease),
                    size,
                },
                force_copy: false,
                retry_copy_ns: 0,
            }) {
                progress.accepted.fetch_add(1, Relaxed);
            } else {
                self.remaining_wire_bytes.fetch_add(wire, Relaxed);
                ledger.loss(
                    Span::frame(id),
                    now,
                    Layer::Acquisition,
                    Reason::QueueFull,
                    false,
                );
            }
        }
        report
    }
}
