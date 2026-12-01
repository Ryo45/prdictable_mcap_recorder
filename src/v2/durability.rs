mod group;
mod journal;
mod worker;

use std::collections::VecDeque;
use std::fs::File;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, mpsc::TryRecvError};
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;

use self::group::Group;
use self::journal::{Journal, JournalReport};
use super::adapter::FrameId;
use super::config::{DurabilityMode, MS, Settings};
use super::integrity::{Ledger, Reason};
use super::metrics::{Progress, SourceProgress, Warning};
use super::storage::Backend;
use crate::metrics::ns;

const SYNC_INTERVAL_LIMIT: usize = 256;

#[derive(Clone, Copy)]
pub(super) struct CommitBoundary {
    pub end_offset: u64,
    pub prefix_crc32: Option<u32>,
    pub finalized: bool,
}

pub(super) struct RecordingBounds {
    pub first_message_offset: u64,
    pub max_wire_frame: u64,
    pub measure: bool,
}

enum CommitExecution {
    Barrier(Journal),
    Overlap(worker::Worker),
}

pub struct Submitted {
    pub request_id: u64,
    pub frame_id: FrameId,
    pub offset: u64,
    pub wire_len: u64,
    pub size: u64,
    pub now: u64,
    pub queued_ns: u64,
}

#[derive(Default, Serialize)]
pub struct DurabilityReport {
    pub journal_synced: bool,
    pub final_data_synced: bool,
    pub data_syncs: u64,
    pub journal_syncs: u64,
    pub journal_groups_written: u64,
    pub worker_cpu_ns: u64,
    pub sync_failures: u64,
    pub barrier_ns: u64,
    pub journal: JournalReport,
    pub pending_peak: usize,
    pub max_uncertain_bytes: u64,
    pub backpressure_ns: u64,
    pub data_sync_overlap_ns: u64,
    pub completions_during_sync: u64,
    pub worker_failures: u64,
    pub journal_wait_ns: u64,
    pub final_drain_ns: u64,
    pub group_confirmation: Option<crate::metrics::Latency>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sync_intervals: Vec<SyncInterval>,
    #[serde(skip_serializing_if = "is_zero")]
    pub sync_intervals_omitted: u64,
}

fn is_zero(count: &u64) -> bool {
    *count == 0
}

#[derive(Serialize)]
pub struct SyncInterval {
    group: u64,
    sealed_ns: u64,
    start_ns: u64,
    end_ns: u64,
    journal_returned_ns: Option<u64>,
    message_wire_bytes: u64,
    end_offset: u64,
    data_synced: bool,
    journal_synced: bool,
}

pub struct Coordinator<'a> {
    start: Instant,
    settings: &'a Settings,
    progress: &'a Progress,
    sources: &'a [SourceProgress],
    group: Group,
    execution: CommitExecution,
    pending: VecDeque<Arc<Mutex<Group>>>,
    pending_bytes: u64,
    max_wire_frame: u64,
    spares: Vec<Group>,
    confirmed_groups: u64,
    confirmation: crate::metrics::Histogram,
    report: DurabilityReport,
    measure: bool,
}

impl<'a> Coordinator<'a> {
    pub fn new(
        start: Instant,
        settings: &'a Settings,
        progress: &'a Progress,
        sources: &'a [SourceProgress],
        commits: File,
        bounds: RecordingBounds,
        backend: &Backend,
    ) -> Result<Self> {
        let journal = Journal::new(commits);
        let limit = settings.durability.sealed_limit();
        let execution = match settings.durability.mode {
            DurabilityMode::Barrier => CommitExecution::Barrier(journal),
            DurabilityMode::Overlap => CommitExecution::Overlap(worker::Worker::new(
                backend.clone_data_file()?,
                journal,
                settings.faults.clone(),
                limit,
                start,
                bounds.measure,
            )?),
        };
        let report = DurabilityReport {
            sync_intervals: Vec::with_capacity(if bounds.measure {
                SYNC_INTERVAL_LIMIT
            } else {
                0
            }),
            ..Default::default()
        };
        Ok(Self {
            start,
            settings,
            progress,
            sources,
            group: Group::new(settings, bounds.first_message_offset, sources.len()),
            execution,
            pending: VecDeque::with_capacity(limit),
            pending_bytes: 0,
            max_wire_frame: bounds.max_wire_frame,
            spares: Vec::with_capacity(limit),
            confirmed_groups: 0,
            confirmation: crate::metrics::Histogram::default(),
            report,
            measure: bounds.measure,
        })
    }
    pub fn submitted(&mut self, event: Submitted) -> Result<()> {
        self.group.submit(event)?;
        self.report.max_uncertain_bytes = self
            .report
            .max_uncertain_bytes
            .max(self.pending_bytes + self.group.wire_bytes());
        Ok(())
    }
    pub fn completed(&mut self, request: u64, frame: FrameId, success: bool) -> Result<()> {
        self.group.complete(request, frame, success)?;
        if self.syncing() != 0 {
            self.report.completions_during_sync += 1;
        }
        Ok(())
    }
    pub fn due(&self, now: u64, offset: u64) -> bool {
        self.group.due(now, offset, self.settings) || (!self.group.is_empty() && !self.can_submit())
    }
    pub fn is_empty(&self) -> bool {
        self.group.is_empty()
    }
    pub fn groups(&self) -> u64 {
        self.confirmed_groups
    }
    pub fn unknown(&mut self, ledger: &mut Ledger<'_>, now: u64, reason: Reason) {
        self.group.unknown(ledger, now, reason);
    }
    pub fn into_report(mut self) -> DurabilityReport {
        if let CommitExecution::Barrier(journal) = &self.execution {
            self.report.journal = journal.report;
        }
        self.report.group_confirmation = Some(self.confirmation.summary());
        self.report
    }

    pub fn seal(
        &mut self,
        backend: &Backend,
        boundary: CommitBoundary,
        ledger: &mut Ledger<'_>,
    ) -> Result<()> {
        self.group
            .validate_boundary(boundary.end_offset, boundary.finalized)?;
        if matches!(self.execution, CommitExecution::Overlap(_)) {
            return self.enqueue_sealed_group(boundary);
        }
        let timer = Instant::now();
        self.report.pending_peak = self.report.pending_peak.max(1);
        self.progress.writer_blocked_until_ns.store(
            ns(self.start.elapsed())
                .saturating_add(self.settings.storage_profile.max_sync_ms.unwrap_or(0) * MS),
            Relaxed,
        );
        let result = self.sync_barrier_group(backend, boundary);
        let now = ns(self.start.elapsed());
        self.report.barrier_ns += ns(timer.elapsed());
        self.progress.writer_blocked_until_ns.store(now, Relaxed);
        if result.is_err() {
            self.unknown(ledger, now, Reason::SyncFailure);
            self.progress.warn(Warning::DurabilityUnknown, now);
        }
        result
    }

    fn sync_barrier_group(&mut self, backend: &Backend, boundary: CommitBoundary) -> Result<()> {
        let timer = Instant::now();
        let sealed_ns = self.measure.then(|| ns(self.start.elapsed()));
        if let Some(delay) = self.settings.faults.durability_sync_delay_ms {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let sync_start = self.measure.then(|| ns(self.start.elapsed()));
        let result = backend.sync(self.group.id());
        let latency = ns(timer.elapsed());
        let data_synced_at = ns(self.start.elapsed());
        self.progress.sync_time.lock().unwrap().record(latency);
        if self
            .settings
            .storage_profile
            .max_sync_ms
            .is_some_and(|bound| latency > bound * MS)
        {
            self.progress
                .warn(Warning::ContractViolation, data_synced_at);
        }
        if result.is_err() {
            self.report.sync_failures += 1;
            if let Some((sealed_ns, start_ns)) = sealed_ns.zip(sync_start) {
                self.record_interval(SyncInterval {
                    group: self.group.id(),
                    sealed_ns,
                    start_ns,
                    end_ns: data_synced_at,
                    journal_returned_ns: None,
                    message_wire_bytes: self.group.wire_bytes(),
                    end_offset: boundary.end_offset,
                    data_synced: false,
                    journal_synced: false,
                });
            }
        }
        result.with_context(|| format!("sync group {}", self.group.id()))?;
        self.report.data_syncs += 1;
        self.report.final_data_synced = boundary.finalized;
        let CommitExecution::Barrier(journal) = &mut self.execution else {
            unreachable!("barrier sync requires the local journal");
        };
        let journal_start = Instant::now();
        let commit = journal.commit_group(
            &mut self.group,
            boundary,
            data_synced_at,
            self.settings.faults.journal_fail_group,
        );
        self.report.journal_wait_ns += ns(journal_start.elapsed());
        self.report.journal_groups_written += u64::from(commit.written);
        if let Some((sealed_ns, start_ns)) = sealed_ns.zip(sync_start) {
            self.record_interval(SyncInterval {
                group: self.group.id(),
                sealed_ns,
                start_ns,
                end_ns: data_synced_at,
                journal_returned_ns: Some(ns(self.start.elapsed())),
                message_wire_bytes: self.group.wire_bytes(),
                end_offset: boundary.end_offset,
                data_synced: true,
                journal_synced: commit.result.is_ok(),
            });
        }
        if commit.result.is_err() {
            self.progress.journal_failures.fetch_add(1, Relaxed);
        }
        commit.result?;
        self.report.journal_syncs += 1;
        self.confirmed_groups += 1;
        self.confirmation.record(ns(timer.elapsed()));
        self.report.journal_synced = boundary.finalized;
        self.group.publish(
            boundary.end_offset,
            ns(self.start.elapsed()),
            self.progress,
            self.sources,
            boundary.prefix_crc32.is_some(),
        );
        self.progress.last_sync_ns.store(data_synced_at, Relaxed);
        Ok(())
    }

    pub fn syncing(&self) -> u64 {
        match &self.execution {
            CommitExecution::Barrier(_) => 0,
            CommitExecution::Overlap(worker) => worker.syncing_group(),
        }
    }

    pub fn observe_submit_overlap(&mut self, syncing: u64, elapsed: u64) {
        if syncing != 0 && syncing == self.syncing() {
            self.report.data_sync_overlap_ns += elapsed;
        }
    }

    pub fn can_submit(&self) -> bool {
        matches!(self.execution, CommitExecution::Barrier(_))
            || (self
                .pending_bytes
                .saturating_add(self.group.wire_bytes())
                .saturating_add(self.max_wire_frame)
                <= self.settings.durability.max_pending_bytes)
    }

    pub fn can_seal(&self) -> bool {
        matches!(self.execution, CommitExecution::Barrier(_))
            || self.pending.len() < self.settings.durability.sealed_limit()
    }

    pub fn waiting(&mut self, elapsed: u64) {
        self.report.backpressure_ns += elapsed;
    }

    fn record_interval(&mut self, interval: SyncInterval) {
        if self.report.sync_intervals.len() < SYNC_INTERVAL_LIMIT {
            self.report.sync_intervals.push(interval);
        } else {
            self.report.sync_intervals_omitted += 1;
        }
    }

    fn enqueue_sealed_group(&mut self, boundary: CommitBoundary) -> Result<()> {
        ensure!(self.can_seal(), "durability queue limit");
        let mut next = self
            .spares
            .pop()
            .unwrap_or_else(|| Group::new(self.settings, boundary.end_offset, self.sources.len()));
        next.reset(
            self.group.id() + 1,
            self.group.next_request(),
            boundary.end_offset,
        );
        let bytes = self.group.wire_bytes();
        let sealed = Arc::new(Mutex::new(std::mem::replace(&mut self.group, next)));
        let job = worker::Job {
            group: sealed.clone(),
            boundary,
            sealed_at: ns(self.start.elapsed()),
        };
        let CommitExecution::Overlap(worker) = &self.execution else {
            unreachable!("sealed groups are queued only in overlap mode");
        };
        if worker.try_submit(job).is_err() {
            self.group = Arc::try_unwrap(sealed).ok().unwrap().into_inner().unwrap();
            self.report.worker_failures += 1;
            bail!("durability worker rejected sealed group");
        }
        self.pending_bytes += bytes;
        self.pending.push_back(sealed);
        self.report.pending_peak = self.report.pending_peak.max(self.pending.len());
        Ok(())
    }

    pub fn poll(&mut self, ledger: &mut Ledger<'_>) -> Result<()> {
        self.receive(false, ledger)
    }

    pub fn drain(&mut self, ledger: &mut Ledger<'_>) -> Result<()> {
        let start = Instant::now();
        let mut result = Ok(());
        while !self.pending.is_empty() {
            if let Err(error) = self.receive(true, ledger) {
                result = Err(error);
            }
        }
        self.report.final_drain_ns += ns(start.elapsed());
        result
    }

    fn receive(&mut self, wait: bool, ledger: &mut Ledger<'_>) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let CommitExecution::Overlap(worker) = &self.execution else {
            unreachable!("sealed groups are queued only in overlap mode");
        };
        let result = worker.receive(wait);
        let result = match result {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return Ok(()),
            Err(TryRecvError::Disconnected) => {
                let now = ns(self.start.elapsed());
                self.report.worker_failures += 1;
                self.progress.warn(Warning::DurabilityUnknown, now);
                for sealed in self.pending.drain(..) {
                    sealed
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .unknown(ledger, now, Reason::SyncFailure);
                }
                self.pending_bytes = 0;
                bail!("durability worker stopped with unconfirmed groups");
            }
        };
        let mut group = Arc::try_unwrap(self.pending.pop_front().unwrap())
            .ok()
            .unwrap()
            .into_inner()
            .unwrap();
        self.pending_bytes -= group.wire_bytes();
        if result.id != group.id() {
            group.unknown(ledger, result.confirmed_at, Reason::SyncFailure);
            self.report.worker_failures += 1;
            bail!("durability worker reported unexpected group");
        }
        if let Some((start_ns, end_ns)) = result.sync_window {
            self.record_interval(SyncInterval {
                group: result.id,
                sealed_ns: result.sealed_at,
                start_ns,
                end_ns,
                journal_returned_ns: result.data_synced_at.map(|_| result.confirmed_at),
                message_wire_bytes: group.wire_bytes(),
                end_offset: result.boundary.end_offset,
                data_synced: result.data_synced_at.is_some(),
                journal_synced: result.error.is_none(),
            });
        }
        if let Some(latency) = result.sync_elapsed {
            self.progress.sync_time.lock().unwrap().record(latency);
            if self
                .settings
                .storage_profile
                .max_sync_ms
                .is_some_and(|bound| latency > bound * MS)
            {
                self.progress
                    .warn(Warning::ContractViolation, result.confirmed_at);
            }
            if let Some(now) = result.data_synced_at {
                self.report.data_syncs += 1;
                self.report.final_data_synced = result.boundary.finalized;
                self.progress.last_sync_ns.store(now, Relaxed);
            } else {
                self.report.sync_failures += 1;
            }
        }
        if self.report.journal.failures < result.journal.failures {
            self.progress.journal_failures.fetch_add(1, Relaxed);
        }
        self.report.journal = result.journal;
        self.report.journal_groups_written += u64::from(result.journal_written);
        self.report.worker_cpu_ns += result.cpu_ns;
        if let Some(error) = result.error {
            group.unknown(ledger, result.confirmed_at, Reason::SyncFailure);
            self.progress
                .warn(Warning::DurabilityUnknown, result.confirmed_at);
            bail!(error);
        }
        self.report.journal_syncs += 1;
        self.report.journal_synced = result.boundary.finalized;
        self.confirmed_groups += 1;
        self.confirmation
            .record(result.confirmed_at.saturating_sub(result.sealed_at));
        group.publish(
            result.boundary.end_offset,
            result.confirmed_at,
            self.progress,
            self.sources,
            result.boundary.prefix_crc32.is_some(),
        );
        self.spares.push(group);
        Ok(())
    }
}
