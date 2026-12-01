use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use rustix::time::ClockId;
use serde::Serialize;

use super::codec;
use super::config::{BackendConfig, SourceConfig};
use super::source::{Receipt, SourceBackend};
use super::transform::{Pipeline, Transform};
use crate::metrics::{cpu_ns, ns};
use crate::v2::{
    adapter::{Frame, FrameId, Payload, PublishTime},
    integrity::{Layer, Ledger, Reason, Span},
    layout::MESSAGE_HEADER_BYTES,
    metrics::{Progress, SourceProgress},
    pool::{Lease, Pool},
    queue::{Job, Queue},
};

#[derive(Default, Serialize)]
pub(super) struct ReceiveReport {
    kernel_drops_observed: Option<u64>,
    pub(super) receive_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) metrics: Option<Measurements>,
}

#[derive(Default, Serialize)]
pub(super) struct Measurements {
    pub received_payload_bytes: u64,
    pub first_receive_ns: Option<u64>,
    pub last_receive_ns: Option<u64>,
    pub accepted_payload_bytes: u64,
    pub last_accepted_ns: Option<u64>,
    pub accepted_record_bytes: u64,
    pub transform_input_bytes: u64,
    pub transform_output_bytes: u64,
    pub identity_copy_bytes: u64,
    pub receive_ns: u64,
    pub transform_ns: u64,
    pub pool_exhausted: u64,
    pub queue_full: u64,
    pub thread_cpu_ns: u64,
    pub backend_usage: Option<super::source::BackendUsage>,
    pub generator: Option<super::direct::GeneratorReport>,
}

pub(super) struct Ingress<'a> {
    pub(super) queue: &'a Queue,
    pub(super) progress: &'a Progress,
    pub(super) output_limit_reached: &'a AtomicBool,
    pub(super) remaining_wire_bytes: &'a AtomicU64,
    pub(super) start: Instant,
    pub(super) input_start_ns: u64,
    pub(super) stop_at_elapsed: Duration,
    pub(super) epoch: u64,
    pub(super) measure: bool,
}

pub(super) struct Capture<'a, 'i> {
    pub ingress: &'i Ingress<'a>,
    pub source: &'i SourceConfig,
    pub pool: &'i Pool,
    pub progress: &'i SourceProgress,
    pub ledger: Ledger<'i>,
    pub stream: u16,
    pub sequence: u64,
}

impl Ingress<'_> {
    pub fn running(&self) -> bool {
        self.start.elapsed() < self.stop_at_elapsed
            && !self.output_limit_reached.load(Relaxed)
            && !self.progress.stopped()
            && !crate::stop::REQUESTED.load(Relaxed)
    }
}

impl Capture<'_, '_> {
    pub fn run_source(mut self, mut backend: Box<dyn SourceBackend>) -> ReceiveReport {
        let mut report = ReceiveReport::default();
        let mut metrics = self.ingress.measure.then(Measurements::default);
        let cpu = self.ingress.measure.then(|| cpu_ns(ClockId::ThreadCPUTime));
        let mut scratch = vec![0; self.source.max_payload_bytes];
        let identity = self.source.transform == Transform::Identity;
        let prefix = if matches!(self.source.backend, BackendConfig::Ros2 { .. }) {
            0
        } else {
            codec::HEADER
        };
        let mut pipeline = match Pipeline::new(self.source.transform) {
            Ok(value) => value,
            Err(error) => {
                report.receive_error = Some(error.to_string());
                return report;
            }
        };
        let mut previous_drops = 0_u32;
        let mut receive_lease = None;
        while self.ingress.running() {
            if identity && !backend.has_partial_payload() {
                receive_lease = self
                    .pool
                    .acquire(ns(self.ingress.start.elapsed()))
                    .map(|(lease, _)| lease);
            }
            // When the pool is full, consume and classify the record using the
            // same bounded scratch path. A split pipe payload keeps its first
            // destination even if a lease becomes available during the read.
            let destination = receive_lease
                .as_mut()
                .map_or(scratch.as_mut_slice(), |lease| {
                    &mut lease.bytes_mut()[prefix..]
                });
            let timer = self.ingress.measure.then(Instant::now);
            let receipt = backend.receive(destination);
            if let Some((metrics, timer)) = metrics.as_mut().zip(timer) {
                metrics.receive_ns += ns(timer.elapsed());
            }
            let receipt = match receipt {
                Ok(Some(value)) => value,
                Ok(None) => {
                    if !backend.has_partial_payload() {
                        drop(receive_lease.take());
                    }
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
            let lease = receive_lease.take();
            let now = ns(self.ingress.start.elapsed());
            if let Some(drops) = receipt.drops {
                *report.kernel_drops_observed.get_or_insert(0) +=
                    u64::from(drops.wrapping_sub(previous_drops));
                previous_drops = drops;
            }
            let Some(id) = self.observe(&mut report, metrics.as_mut(), receipt.length, now) else {
                break;
            };
            if receipt.truncated {
                self.loss(
                    id,
                    now,
                    Layer::Source,
                    if matches!(self.source.backend, BackendConfig::Udp { .. }) {
                        Reason::DatagramTruncated
                    } else {
                        Reason::SourcePayloadTooLarge
                    },
                );
                continue;
            }
            if let Some(mut lease) = lease {
                let size = prefix + receipt.length;
                let timer = self.ingress.measure.then(Instant::now);
                let encoded = codec::write_envelope(
                    receipt.metadata,
                    receipt.length,
                    Transform::Identity,
                    lease.bytes_mut(),
                );
                if let Some((metrics, timer)) = metrics.as_mut().zip(timer) {
                    metrics.transform_ns += ns(timer.elapsed());
                    metrics.transform_input_bytes += receipt.length as u64;
                    if encoded.is_ok() {
                        metrics.transform_output_bytes += receipt.length as u64;
                    }
                }
                if encoded.is_ok() {
                    self.enqueue_received(id, now, receipt, lease, size, metrics.as_mut());
                } else {
                    self.loss(id, now, Layer::Source, Reason::TransformFailure);
                }
                continue;
            }
            // A lease may have returned during a fragmented receive into
            // scratch. One copy in that case preserves the completed record.
            let Some((lease, _)) = self.pool.acquire(now) else {
                self.pool_empty(id, now, metrics.as_mut());
                continue;
            };
            self.encode(
                id,
                now,
                receipt,
                &scratch,
                lease,
                &mut pipeline,
                metrics.as_mut(),
            );
        }
        if let Some((metrics, cpu)) = metrics.as_mut().zip(cpu) {
            metrics.thread_cpu_ns = cpu_ns(ClockId::ThreadCPUTime) - cpu;
            metrics.backend_usage = backend.usage();
        }
        report.metrics = metrics;
        report
    }

    pub fn observe(
        &mut self,
        report: &mut ReceiveReport,
        metrics: Option<&mut Measurements>,
        size: usize,
        now: u64,
    ) -> Option<FrameId> {
        if self.sequence > u64::from(u32::MAX) {
            report.receive_error = Some("MCAP sequence space exhausted".into());
            return None;
        }
        let id = FrameId {
            source: self.stream,
            session_epoch: self.ingress.epoch,
            sequence: self.sequence,
        };
        self.sequence += 1;
        self.progress.generated.fetch_add(1, Relaxed);
        if let Some(metrics) = metrics {
            metrics.received_payload_bytes += size as u64;
            metrics.first_receive_ns.get_or_insert(now);
            metrics.last_receive_ns = Some(now);
        }
        Some(id)
    }

    pub fn pool_empty(&mut self, id: FrameId, now: u64, metrics: Option<&mut Measurements>) {
        if let Some(metrics) = metrics {
            metrics.pool_exhausted += 1;
        }
        self.loss(id, now, Layer::Acquisition, Reason::DmaPoolExhausted);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn encode(
        &mut self,
        id: FrameId,
        now: u64,
        receipt: Receipt,
        bytes: &[u8],
        mut lease: Lease,
        transform: &mut Pipeline,
        mut metrics: Option<&mut Measurements>,
    ) {
        let output = lease.bytes_mut();
        let capacity = output.len();
        let timer = self.ingress.measure.then(Instant::now);
        let encoded = codec::write_envelope(
            receipt.metadata,
            receipt.length,
            self.source.transform,
            output,
        )
        .and_then(|body| {
            let header_len = capacity - body.len();
            transform
                .apply(&bytes[..receipt.length], body)
                .map(|size| (header_len, size))
        });
        if let Some((metrics, timer)) = metrics.as_deref_mut().zip(timer) {
            metrics.transform_ns += ns(timer.elapsed());
            metrics.transform_input_bytes += receipt.length as u64;
        }
        let Ok((header, size)) = encoded else {
            self.loss(id, now, Layer::Source, Reason::TransformFailure);
            return;
        };
        if let Some(metrics) = metrics.as_deref_mut() {
            metrics.transform_output_bytes += size as u64;
            if self.source.transform == Transform::Identity {
                metrics.identity_copy_bytes += size as u64;
            }
        }
        self.enqueue_received(id, now, receipt, lease, header + size, metrics);
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_received(
        &mut self,
        id: FrameId,
        now: u64,
        receipt: Receipt,
        lease: Lease,
        size: usize,
        metrics: Option<&mut Measurements>,
    ) {
        self.enqueue(
            Frame {
                id,
                publish_time: receipt
                    .source_unix_ns
                    .map_or(PublishTime::SinceSessionStart(now), PublishTime::UnixNs),
                captured_ns: now,
                queued_ns: ns(self.ingress.start.elapsed()),
                payload: Payload::Owned(lease),
                size,
            },
            receipt.length,
            metrics,
        );
    }

    pub fn enqueue(&mut self, frame: Frame, input_size: usize, metrics: Option<&mut Measurements>) {
        let size = frame.size as u64;
        let wire = size + MESSAGE_HEADER_BYTES as u64;
        let (id, now, queued_ns) = (frame.id, frame.captured_ns, frame.queued_ns);
        if self
            .ingress
            .remaining_wire_bytes
            .fetch_update(Relaxed, Relaxed, |remaining| remaining.checked_sub(wire))
            .is_err()
        {
            self.loss(id, now, Layer::Source, Reason::OutputLimit);
            self.ingress.output_limit_reached.store(true, Relaxed);
            return;
        }
        if self.ingress.queue.push(Job {
            frame,
            force_copy: false,
            retry_copy_ns: 0,
        }) {
            self.progress.accepted.fetch_add(1, Relaxed);
            if let Some(metrics) = metrics {
                metrics.accepted_payload_bytes += input_size as u64;
                metrics.accepted_record_bytes += size;
                metrics.last_accepted_ns = Some(queued_ns);
            }
        } else {
            self.ingress.remaining_wire_bytes.fetch_add(wire, Relaxed);
            if let Some(metrics) = metrics {
                metrics.queue_full += 1;
            }
            self.loss(id, now, Layer::Acquisition, Reason::QueueFull);
        }
    }

    fn loss(&mut self, id: FrameId, now: u64, layer: Layer, reason: Reason) {
        self.ledger.loss(Span::frame(id), now, layer, reason, false);
    }
}
