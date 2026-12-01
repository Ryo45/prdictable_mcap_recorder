mod codec;
mod config;
mod direct;
mod ingress;
mod loss_index;
mod network;
mod ros;
mod source;
mod transform;
mod verify;

use std::fs::File;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    mpsc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use serde_json::json;

use self::config::LiveConfig;
use self::ingress::{Capture, Ingress};
use super::{
    Clock,
    integrity::{Ledger, Monitor, MonitorFiles},
    layout::{Layout, TAIL_BYTES},
    metrics::{Progress, SourceProgress},
    pool::{Pool, ReturnPolicy},
    queue::Queue,
    storage::Backend,
    writer::Writer,
};
use crate::{
    metrics::ns,
    report::{Outputs, create_new},
};

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 10)]
    duration_sec: u64,
    #[arg(long)]
    allow_large_output: bool,
    /// Collect per-source benchmark counters and timing.
    #[arg(long)]
    measure: bool,
}

#[derive(clap::Args)]
pub struct PlanArgs {
    #[arg(long)]
    config: PathBuf,
}

#[derive(clap::Args)]
pub struct VerifyArgs {
    #[arg(long)]
    input: PathBuf,
}

pub fn plan(args: PlanArgs) -> Result<()> {
    let config = LiveConfig::load(&args.config, false)?;
    println!(
        "{}",
        json!({"verdict":"Unknown","reason":"external arrival and storage bounds are unqualified",
        "max_wire_message_bytes":config.max_wire_message_bytes,
        "estimated_local_bytes":config.estimated_local_bytes,
        "output_limit_bytes":config.settings.record.max_output_bytes})
    );
    Ok(())
}

pub fn run(args: Args) -> Result<()> {
    run_recording(args, false)
}

pub fn run_images(args: Args) -> Result<()> {
    run_recording(args, true)
}

fn run_recording(args: Args, direct: bool) -> Result<()> {
    let LiveConfig {
        settings,
        sources: source_configs,
        estimated_local_bytes,
        max_wire_message_bytes,
    } = LiveConfig::load(&args.config, direct)?;
    let measure = direct || args.measure;
    let cpu_start = crate::metrics::cpu_ns(rustix::time::ClockId::ProcessCPUTime);
    ensure!(
        (1..=3600).contains(&args.duration_sec),
        "duration outside 1–3600 seconds"
    );
    let output = Outputs::new(&args.output)?;
    output.check_new()?;
    let commits_path = super::record::commit_path(&args.output)?;
    ensure!(
        commits_path.symlink_metadata().is_err(),
        "commit output exists"
    );
    ensure!(
        args.allow_large_output || settings.record.max_output_bytes <= 256 * 1024 * 1024,
        "explicit large output opt-in required"
    );
    let parent = args
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let fs = rustix::fs::statvfs(parent)?;
    ensure!(
        u128::from(fs.f_bavail) * u128::from(fs.f_frsize)
            >= u128::from(settings.record.max_output_bytes),
        "insufficient space for MCAP budget"
    );
    super::storage::probe(settings.record.writer)?;
    crate::stop::install()?;
    let start = Instant::now();
    let monotonic = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    let monotonic_ns = monotonic.tv_sec as u64 * 1_000_000_000 + monotonic.tv_nsec as u64;
    let epoch = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let clock = Clock::default();
    let pools = source_configs
        .iter()
        .enumerate()
        .map(|(i, s)| {
            Pool::new(
                i,
                s.buffer_count,
                0,
                s.record_capacity(),
                clock.clone(),
                ReturnPolicy::default(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let (backends, registrations): (Vec<_>, Vec<_>) = source_configs
        .iter()
        .enumerate()
        .map(|(i, source)| {
            source::open(source, i, epoch, &pools[i], settings.record.seed)
                .with_context(|| format!("open source {}", source.id))
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let (layout, preamble) = Layout::live(&registrations, epoch)?;
    let remaining_wire_bytes = AtomicU64::new(
        settings
            .record
            .max_output_bytes
            .checked_sub((preamble.len() + TAIL_BYTES) as u64)
            .context("output budget does not fit MCAP metadata")?,
    );
    let file = create_new(&output.data)?;
    let commits = create_new(&commits_path)?;
    let files = MonitorFiles {
        loss: create_new(&output.losses)?,
        csv: create_new(&output.metrics)?,
    };
    let mut summary = create_new(&output.summary)?;
    File::open(parent)?.sync_all()?;
    clock.start_at(start);
    let queue = Queue::new(settings.record.queue_capacity, source_configs.len());
    let progress = Progress::default();
    let sources: Vec<_> = source_configs
        .iter()
        .map(|_| SourceProgress::default())
        .collect();
    let output_limit_reached = AtomicBool::new(false);
    let writer = Writer {
        trace: None,
        start,
        settings: &settings,
        borrow_return_delays_ns: &[],
        sources: &sources,
        progress: &progress,
        queue: &queue,
        max_wire_frame: max_wire_message_bytes,
        measure,
    };
    let live_pools: Vec<_> = source_configs
        .iter()
        .zip(&pools)
        .map(|(source, pool)| (source.id.as_str(), pool))
        .collect();
    let monitor = Monitor {
        live_pools: &live_pools,
        start,
        settings: &settings,
        devices: &[],
        spill: &[],
        sources: &sources,
        progress: &progress,
        queue: &queue,
    };
    let input_start = start.elapsed();
    let record_cpu_start =
        measure.then(|| crate::metrics::cpu_ns(rustix::time::ClockId::ProcessCPUTime));
    let ingress = Ingress {
        queue: &queue,
        progress: &progress,
        output_limit_reached: &output_limit_reached,
        remaining_wire_bytes: &remaining_wire_bytes,
        stop_at_elapsed: input_start + Duration::from_secs(args.duration_sec),
        input_start_ns: ns(input_start),
        start,
        epoch,
        measure,
    };
    let (sender, receiver) = mpsc::sync_channel(settings.record.loss_queue_capacity);
    let (writer_report, monitor_report, captures, input_end) = std::thread::scope(|scope| {
        let monitor = scope.spawn(|| monitor.run(receiver, files));
        let writer_ledger = Ledger::new(sender.clone(), &progress, &sources);
        let writer = scope.spawn(|| match Backend::for_recording(&settings, Some(file)) {
            Ok(backend) => writer.run(writer_ledger, backend, layout, &preamble, commits),
            Err(error) => {
                progress.abort.store(true, Relaxed);
                super::writer::WriterReport {
                    error: Some(format!("initialize backend: {error:#}")),
                    ..Default::default()
                }
            }
        });
        let mut handles = Vec::new();
        for (i, input) in backends.into_iter().enumerate() {
            let ledger = Ledger::new(sender.clone(), &progress, &sources);
            let (ingress, cfg, pool, source) =
                (&ingress, &source_configs[i], &pools[i], &sources[i]);
            handles.push(scope.spawn(move || {
                let capture = Capture {
                    ingress,
                    source: cfg,
                    pool,
                    progress: source,
                    ledger,
                    stream: i as u16,
                    sequence: 0,
                };
                match input {
                    source::Input::Network(backend) => capture.run_source(backend),
                    source::Input::Images(images) => images.run(capture),
                }
            }));
        }
        drop(sender);
        let captures = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let input_end = start.elapsed();
        queue.close();
        (
            writer.join().unwrap(),
            monitor.join().unwrap(),
            captures,
            input_end,
        )
    });
    let mut rows = Vec::new();
    let mut consistent = true;
    for (index, ((config, source), receive)) in source_configs
        .iter()
        .zip(&sources)
        .zip(captures)
        .enumerate()
    {
        let counts = source.report();
        consistent &= receive.receive_error.is_none()
            && counts.unknown == 0
            && counts.generated == counts.accepted + counts.before_accept_loss
            && counts.accepted == counts.committed + counts.after_accept_loss;
        let mut row = json!({"id":config.id,"source_kind":config.backend.name(),"counts":counts,"receive":receive});
        if measure {
            row["pool"] = json!(pools[index].report(ns(start.elapsed())));
        }
        rows.push(row);
    }
    let returned = progress.in_flight.load(Relaxed) == 0
        && queue.snapshot().depth == 0
        && pools
            .iter()
            .all(|pool| pool.levels(ns(start.elapsed())).held == 0);
    let ok = consistent
        && returned
        && writer_report.error.is_none()
        && monitor_report.error.is_none()
        && writer_report.final_sync
        && writer_report.durability.journal_synced
        && monitor_report.loss_synced
        && progress.journal_failures.load(Relaxed) == 0;
    let mut result = json!({"live_version":1,"ok":ok,"session_epoch":epoch,"sources":rows,"writer":writer_report,
        "durability":writer_report.durability,"loss_log_synced":monitor_report.loss_synced,"all_resources_returned":returned,
        "journal_failures":progress.journal_failures.load(Relaxed),
        "queue_peak":queue.snapshot().peak,"memory_estimate":estimated_local_bytes,
        "peak_rss_bytes":crate::metrics::rss_bytes().1,"elapsed_ns":ns(start.elapsed()),
        "committed_payload_bytes":progress.committed_bytes.load(Relaxed),
        "cpu_ns":crate::metrics::cpu_ns(rustix::time::ClockId::ProcessCPUTime)-cpu_start,
        "output_limit_reached":output_limit_reached.load(Relaxed)});
    if measure {
        result["measurement"] = json!({"session_start_monotonic_ns":monotonic_ns,
            "input_start_ns":ns(input_start), "input_end_ns":ns(input_end),
            "records_synced_at_ns":writer_report.end_elapsed_ns,
            "recorder_cpu_ns": crate::metrics::cpu_ns(rustix::time::ClockId::ProcessCPUTime) - record_cpu_start.unwrap(),
            "written_record_bytes":progress.written_bytes.load(Relaxed),
            "written_wire_bytes":progress.written_wire_bytes.load(Relaxed),
            "peak_in_flight":progress.peak_in_flight.load(Relaxed),
            "peak_borrowed_in_flight":progress.peak_borrowed_in_flight.load(Relaxed),
            "copyout_bytes":progress.copy_bytes.load(Relaxed),
            "queue_wait_ns":progress.queue_wait.lock().unwrap().summary(),
            "io_ns":progress.submit_to_complete.lock().unwrap().summary(),
            "sync_ns":progress.sync_time.lock().unwrap().summary(),
            "monitor_cpu_ns":monitor_report.monitor_cpu_ns});
    }
    serde_json::to_writer_pretty(&mut summary, &result)?;
    summary.sync_data()?;
    ensure!(
        ok,
        "live recording incomplete; inspect {}",
        output.summary.display()
    );
    Ok(())
}

pub fn verify(args: VerifyArgs) -> Result<()> {
    verify::run(&args.input)
}

pub(super) fn validate_message(encoding: &str, data: &[u8], max: usize) -> Result<()> {
    codec::validate(encoding, data, max)
}
