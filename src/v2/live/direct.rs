use std::fs::File;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use rustix::time::ClockId;
use serde::{Deserialize, Serialize};

use super::{
    codec::{self, Metadata},
    ingress::{Capture, Measurements, ReceiveReport},
    source::Receipt,
    transform::{Pipeline, Transform},
};
use crate::metrics::{Histogram, Latency, cpu_ns, ns};
use crate::v2::{
    adapter::{Frame, Payload, PublishTime},
    config::{NS, US},
    pool::Pool,
};

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Copy,
    Borrow,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Pattern {
    Random,
    Constant,
    #[serde(rename = "random-prefix")]
    RandomPrefix,
    File,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    Rgb8,
    Mono8,
    Bytes,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub width: usize,
    pub height: usize,
    format: Format,
    mode: Mode,
    pattern: Pattern,
    pub frames: usize,
    pub fps: u64,
    /// Number of scheduled offers (including missed ticks), before the time cap.
    pub offer_limit: Option<u64>,
    #[serde(default)]
    phase_us: u64,
    #[serde(default)]
    catch_up: bool,
    frame_bytes: Option<usize>,
    raw_file: Option<PathBuf>,
}

impl Config {
    pub fn payload_bytes(&self) -> Result<usize> {
        ensure!(
            (1..=64).contains(&self.frames) && self.fps <= 100_000 && self.phase_us <= 1_000_000,
            "invalid image dataset count, frame rate or phase"
        );
        ensure!(
            self.offer_limit
                .is_none_or(|n| (1..=u64::from(u32::MAX) + 1).contains(&n)),
            "invalid image offer limit"
        );
        ensure!(
            matches!(self.pattern, Pattern::File) == self.raw_file.is_some(),
            "file pattern requires raw_file and synthetic patterns forbid it"
        );
        match self.format {
            Format::Bytes => {
                ensure!(
                    self.width == 0 && self.height == 0,
                    "bytes format requires width=height=0"
                );
                self.frame_bytes
                    .ok_or_else(|| anyhow::anyhow!("bytes format requires frame_bytes"))
            }
            format => {
                ensure!(
                    self.frame_bytes.is_none() && self.width > 0 && self.height > 0,
                    "pixel dimensions define frame_bytes"
                );
                self.width
                    .checked_mul(self.height)
                    .and_then(|n| n.checked_mul(if matches!(format, Format::Rgb8) { 3 } else { 1 }))
                    .ok_or_else(|| anyhow::anyhow!("image size overflow"))
            }
        }
    }

    pub fn borrowed(&self) -> bool {
        matches!(self.mode, Mode::Borrow)
    }

    pub fn format(&self) -> &'static str {
        match self.format {
            Format::Rgb8 => "rgb8",
            Format::Mono8 => "mono8",
            Format::Bytes => "bytes",
        }
    }
}

pub(super) struct Images {
    config: Config,
    raws: Vec<Box<[u8]>>,
    size: usize,
    pub hashes: Vec<u32>,
    pub preparation_ns: u64,
}

#[derive(Serialize)]
pub(super) struct GeneratorReport {
    offered: u64,
    offered_payload_bytes: u64,
    nominal_bps: Option<u64>,
    missed_schedule: u64,
    rejected: u64,
    unpaced_waits: u64,
    first_offer_ns: Option<u64>,
    last_offer_ns: Option<u64>,
    first_due_ns: Option<u64>,
    last_due_ns: Option<u64>,
    set_bytes: u64,
    preparation_ns: u64,
    submit_ns: Latency,
    schedule_delay_ns: Latency,
}

impl Images {
    pub fn prepare(
        config: &Config,
        pool: &Pool,
        size: usize,
        stream: usize,
        seed: u64,
    ) -> Result<Self> {
        let preparation = Instant::now();
        let raw_file = config
            .raw_file
            .as_ref()
            .map(|path| -> Result<File> {
                ensure!(
                    path.metadata()?.is_file(),
                    "image set must be a regular file"
                );
                let file = File::open(path).context("open raw image set")?;
                ensure!(
                    file.metadata()?.len() == (config.frames * size) as u64,
                    "raw image set must contain exactly frames * frame_bytes bytes"
                );
                Ok(file)
            })
            .transpose()?;
        let mut hashes = vec![0; config.frames];
        let mut fill = |index: usize, image: &mut [u8]| -> Result<()> {
            let seed = seed ^ ((stream as u64) << 32) ^ index as u64;
            match config.pattern {
                Pattern::Constant => image.fill(seed as u8),
                Pattern::Random => randomize(image, seed),
                Pattern::RandomPrefix => {
                    let random_len = image.len().div_ceil(16);
                    let (prefix, suffix) = image.split_at_mut(random_len);
                    randomize(prefix, seed);
                    suffix.fill(seed as u8);
                }
                Pattern::File => raw_file
                    .as_ref()
                    .expect("validated file dataset")
                    .read_exact_at(image, (index * size) as u64)
                    .context("prefill raw image frame")?,
            }
            hashes[index] = crc32fast::hash(image);
            Ok(())
        };
        let mut raws = Vec::new();
        if config.borrowed() {
            pool.initialize_with_crc32(|index, bytes| {
                let (header, body) = bytes.split_at_mut(codec::HEADER);
                fill(index, body)?;
                codec::image_header(header, size, index, Transform::Identity);
                Ok(())
            })?;
        } else {
            raws.try_reserve_exact(config.frames)?;
            for index in 0..config.frames {
                let mut bytes = Vec::new();
                bytes.try_reserve_exact(size)?;
                bytes.resize(size, 0);
                fill(index, &mut bytes)?;
                raws.push(bytes.into_boxed_slice());
            }
        }
        Ok(Self {
            config: config.clone(),
            raws,
            size,
            hashes,
            preparation_ns: ns(preparation.elapsed()),
        })
    }

    pub fn run(self, mut capture: Capture<'_, '_>) -> ReceiveReport {
        let mut report = ReceiveReport::default();
        let mut metrics = Measurements::default();
        let mut transform = match Pipeline::new(capture.source.transform) {
            Ok(value) => value,
            Err(error) => {
                report.receive_error = Some(error.to_string());
                return report;
            }
        };
        let begin = capture
            .ingress
            .input_start_ns
            .saturating_add(self.config.phase_us * US);
        let borrowed = self.config.borrowed();
        let mut attempt = 0;
        let mut missed = 0;
        let mut blocked = 0;
        let mut first_offer = None;
        let mut last_offer = None;
        let mut first_due = None;
        let mut last_due = None;
        let mut delay = Histogram::default();
        let mut submit = Histogram::default();
        let cpu_start = cpu_ns(ClockId::ThreadCPUTime);
        while capture.ingress.running()
            && self.config.offer_limit.is_none_or(|limit| attempt < limit)
        {
            let now = ns(capture.ingress.start.elapsed());
            let Some((due, skipped)) = next_offer(&self.config, begin, now, attempt) else {
                break;
            };
            if now < due {
                std::thread::sleep(Duration::from_nanos((due - now).min(2_000 * US)));
                continue;
            }
            if let Some(limit) = self.config.offer_limit
                && skipped >= limit - attempt
            {
                missed += limit - attempt;
                break;
            }
            let index = capture.sequence as usize % self.config.frames;
            let lease = capture.pool.acquire_slot(borrowed.then_some(index), now);
            if lease.is_none() && self.config.fps == 0 {
                blocked += 1;
                std::thread::sleep(Duration::from_micros(25));
                continue;
            }
            let Some(id) = capture.observe(&mut report, Some(&mut metrics), self.size, now) else {
                break;
            };
            let timer = Instant::now();
            first_offer.get_or_insert(now);
            last_offer = Some(now);
            if self.config.fps != 0 {
                delay.record(now - due);
                first_due.get_or_insert(due);
                last_due = Some(due);
            }
            missed += skipped;
            attempt += skipped + 1;
            match lease {
                None => capture.pool_empty(id, now, Some(&mut metrics)),
                Some((lease, _)) if borrowed => capture.enqueue(
                    Frame {
                        id,
                        publish_time: PublishTime::SinceSessionStart(now),
                        captured_ns: now,
                        queued_ns: ns(capture.ingress.start.elapsed()),
                        payload: Payload::Borrowed(lease),
                        size: self.size + codec::HEADER,
                    },
                    self.size,
                    Some(&mut metrics),
                ),
                Some((lease, _)) => capture.encode(
                    id,
                    now,
                    Receipt {
                        metadata: Metadata::Image { index },
                        length: self.size,
                        truncated: false,
                        drops: None,
                        source_unix_ns: None,
                    },
                    &self.raws[index],
                    lease,
                    &mut transform,
                    Some(&mut metrics),
                ),
            }
            submit.record(ns(timer.elapsed()));
        }
        metrics.thread_cpu_ns = cpu_ns(ClockId::ThreadCPUTime) - cpu_start;
        metrics.generator = Some(GeneratorReport {
            offered: capture.sequence,
            offered_payload_bytes: metrics.received_payload_bytes,
            nominal_bps: (self.config.fps != 0).then_some(self.config.fps * self.size as u64),
            missed_schedule: missed,
            rejected: capture.sequence
                - capture
                    .progress
                    .accepted
                    .load(std::sync::atomic::Ordering::Relaxed),
            unpaced_waits: blocked,
            first_offer_ns: first_offer,
            last_offer_ns: last_offer,
            first_due_ns: first_due,
            last_due_ns: last_due,
            set_bytes: (self.config.frames * self.size) as u64,
            preparation_ns: self.preparation_ns,
            submit_ns: submit.summary(),
            schedule_delay_ns: delay.summary(),
        });
        report.metrics = Some(metrics);
        report
    }
}

fn next_offer(config: &Config, begin: u64, now: u64, index: u64) -> Option<(u64, u64)> {
    if config.fps == 0 {
        return Some((now, 0));
    }
    let scheduled = if config.catch_up {
        index
    } else {
        // Latest tick whose floor(index * NS / fps) is <= now.
        let latest = (u128::from(now.saturating_sub(begin) + 1) * u128::from(config.fps) - 1)
            / u128::from(NS);
        index.max(u64::try_from(latest).ok()?)
    };
    let offset =
        u64::try_from(u128::from(scheduled) * u128::from(NS) / u128::from(config.fps)).ok()?;
    Some((begin.saturating_add(offset), scheduled - index))
}

fn randomize(image: &mut [u8], mut state: u64) {
    for chunk in image.chunks_mut(size_of::<u64>()) {
        state = state.wrapping_add(0x9e3779b97f4a7c15);
        let mut word = state;
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
        word ^= word >> 31;
        chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
    }
}

#[cfg(test)]
#[test]
fn late_paced_generator_uses_absolute_ticks_without_catching_up() {
    let mut config: Config = toml::from_str(
        r#"width=64
height=32
format="mono8"
mode="borrow"
pattern="random"
frames=4
fps=30"#,
    )
    .unwrap();
    let begin = NS;
    assert_eq!(next_offer(&config, begin, begin - 1, 0), Some((begin, 0)));
    assert_eq!(
        next_offer(&config, begin, begin + 70_000_000, 1),
        Some((begin + 66_666_666, 1))
    );
    assert_eq!(
        next_offer(&config, begin, begin + 71_000_000, 3),
        Some((begin + 100_000_000, 0))
    );
    config.catch_up = true;
    assert_eq!(
        next_offer(&config, begin, begin + 70_000_000, 1),
        Some((begin + 33_333_333, 0))
    );
}
