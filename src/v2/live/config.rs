use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use super::{codec, direct, transform::Transform};
use crate::v2::{
    config::{Durability, Record, Settings, WriterMode},
    layout::MESSAGE_HEADER_BYTES,
};

pub(super) const MAX_COMMIT_MESSAGES: usize = 65_536;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputConfig {
    #[serde(default)]
    record: Record,
    #[serde(default)]
    durability: Durability,
    sources: Vec<InputSource>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputSource {
    id: String,
    kind: InputKind,
    bind: Option<SocketAddr>,
    interface: Option<String>,
    #[serde(default)]
    enable_fd: bool,
    #[serde(default)]
    error_frames: bool,
    topic: Option<String>,
    message_type: Option<String>,
    qos: Option<String>,
    bridge: Option<PathBuf>,
    max_payload_bytes: Option<usize>,
    max_transformed_bytes: Option<usize>,
    #[serde(default = "default_buffer_count")]
    buffers: usize,
    #[serde(default)]
    transform: Transform,
    image: Option<direct::Config>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum InputKind {
    Udp,
    SocketCan,
    Ros2,
    Image,
}

fn default_buffer_count() -> usize {
    16
}

pub(super) struct LiveConfig {
    pub settings: Settings,
    pub sources: Vec<SourceConfig>,
    pub estimated_local_bytes: u64,
    pub max_wire_message_bytes: u64,
}

pub(super) struct SourceConfig {
    pub id: String,
    pub backend: BackendConfig,
    pub max_payload_bytes: usize,
    pub buffer_count: usize,
    pub transform: Transform,
    max_transformed_bytes: Option<usize>,
}

pub(super) enum BackendConfig {
    Image(direct::Config),
    Udp {
        bind: SocketAddr,
    },
    SocketCan {
        interface: String,
        enable_fd: bool,
        error_frames: bool,
    },
    Ros2 {
        topic: String,
        message_type: String,
        qos: String,
        bridge: PathBuf,
    },
}

impl BackendConfig {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Image(_) => "image",
            Self::Udp { .. } => "udp",
            Self::SocketCan { .. } => "socketcan",
            Self::Ros2 { .. } => "ros2",
        }
    }
}

impl SourceConfig {
    pub fn record_capacity(&self) -> usize {
        self.max_transformed_bytes.map_or_else(
            || {
                codec::capacity(
                    self.max_payload_bytes,
                    self.transform,
                    matches!(self.backend, BackendConfig::Ros2 { .. }),
                )
            },
            |cap| codec::HEADER + cap,
        )
    }
}

impl InputSource {
    fn validate(self, images: bool) -> Result<SourceConfig> {
        ensure!(
            self.image.is_none() || matches!(self.kind, InputKind::Image),
            "image settings require an image source"
        );
        let max_payload_bytes = match self.kind {
            InputKind::Udp => self.max_payload_bytes.unwrap_or(65_535),
            InputKind::SocketCan => 64,
            InputKind::Ros2 => self.max_payload_bytes.unwrap_or(1024 * 1024),
            InputKind::Image => self
                .image
                .as_ref()
                .context("missing image settings")?
                .payload_bytes()?,
        };
        ensure!(
            (1..=4096).contains(&self.buffers)
                && (1..=16 * 1024 * 1024).contains(&max_payload_bytes),
            "invalid source bounds"
        );
        ensure!(
            self.max_transformed_bytes.is_none_or(|cap| {
                self.transform == Transform::Zstd
                    && (1..=super::transform::output_bound(self.transform, max_payload_bytes))
                        .contains(&cap)
            }),
            "max_transformed_bytes requires zstd and must be within the transform output bound"
        );
        let backend = match self.kind {
            InputKind::Image => {
                ensure!(images, "image sources require record-images");
                let image = self.image.unwrap();
                ensure!(
                    self.max_payload_bytes.is_none(),
                    "image dimensions define the payload size"
                );
                ensure!(
                    !image.borrowed()
                        || (image.frames == self.buffers && self.transform == Transform::Identity),
                    "borrow requires identity and buffers equal to image.frames"
                );
                BackendConfig::Image(image)
            }
            InputKind::Udp => {
                ensure!(
                    max_payload_bytes <= 65_535,
                    "UDP max payload must be <= 65535"
                );
                BackendConfig::Udp {
                    bind: self.bind.context("UDP requires bind")?,
                }
            }
            InputKind::SocketCan => BackendConfig::SocketCan {
                interface: self
                    .interface
                    .filter(|v| !v.is_empty())
                    .context("SocketCAN requires interface")?,
                enable_fd: self.enable_fd,
                error_frames: self.error_frames,
            },
            InputKind::Ros2 => {
                ensure!(
                    self.transform == Transform::Identity && max_payload_bytes >= 4,
                    "ROS 2 CDR requires identity and a valid bound"
                );
                let topic = self
                    .topic
                    .filter(|v| v.starts_with('/'))
                    .context("ROS 2 requires an absolute topic and message_type")?;
                let message_type = self
                    .message_type
                    .filter(|v| v.split('/').count() == 3)
                    .context("ROS 2 requires an absolute topic and message_type")?;
                let qos = self.qos.unwrap_or_else(|| "sensor-data".into());
                ensure!(
                    matches!(qos.as_str(), "sensor-data" | "reliable"),
                    "invalid ROS QoS"
                );
                BackendConfig::Ros2 {
                    topic,
                    message_type,
                    qos,
                    bridge: self
                        .bridge
                        .unwrap_or_else(|| "tools/ros2_raw_bridge.py".into()),
                }
            }
        };
        Ok(SourceConfig {
            id: self.id,
            backend,
            max_payload_bytes,
            buffer_count: self.buffers,
            transform: self.transform,
            max_transformed_bytes: self.max_transformed_bytes,
        })
    }
}

impl LiveConfig {
    pub fn load(path: &Path, images: bool) -> Result<Self> {
        let input: InputConfig = toml::from_str(&std::fs::read_to_string(path)?)?;
        ensure!(
            (1..=32).contains(&input.sources.len()),
            "configure 1–32 sources"
        );
        let mut ids = HashSet::new();
        let mut sources = Vec::with_capacity(input.sources.len());
        for source in input.sources {
            ensure!(
                !source.id.is_empty()
                    && source.id.len() <= 64
                    && source
                        .id
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                    && ids.insert(source.id.clone()),
                "invalid or duplicate source ID"
            );
            sources.push(source.validate(images)?);
        }
        ensure!(
            !images
                || sources
                    .iter()
                    .any(|s| matches!(s.backend, BackendConfig::Image(_))),
            "record-images requires at least one direct image source"
        );
        let mut settings = Settings {
            record: input.record,
            durability: input.durability,
            faults: Default::default(),
            storage_profile: Default::default(),
            copy_profile: Default::default(),
            sources: vec![],
            spill: vec![],
        };
        settings.apply_durability();
        let r = &settings.record;
        let d = &settings.durability;
        let max_wire_message_bytes = (sources
            .iter()
            .map(SourceConfig::record_capacity)
            .max()
            .unwrap_or(0)
            + MESSAGE_HEADER_BYTES) as u64;
        ensure!(
            matches!(r.writer, WriterMode::Sync | WriterMode::IoUring)
                && (1..=256).contains(&r.in_flight)
                && (1..=65536).contains(&r.queue_capacity)
                && (1..=MAX_COMMIT_MESSAGES).contains(&r.commit_messages)
                && r.commit_bytes > 0
                && (1..=3_600_000).contains(&r.commit_interval_ms)
                && (1..=60_000).contains(&r.metrics_interval_ms)
                && (1..=65536).contains(&r.loss_queue_capacity)
                && r.max_output_bytes > 0
                && (1..=64).contains(&d.max_pending_groups)
                && (1..=64).contains(&d.event_queue_capacity)
                && d.max_pending_bytes >= max_wire_message_bytes,
            "invalid recording or durability bounds"
        );
        ensure!(
            r.max_borrowed_in_flight > 0
                || !sources.iter().any(
                    |source| matches!(&source.backend, BackendConfig::Image(cfg) if cfg.borrowed())
                ),
            "borrowed image input requires a positive max_borrowed_in_flight"
        );
        let estimated_local_bytes = sources
            .iter()
            .map(|s| {
                s.record_capacity() as u64 * s.buffer_count as u64
                    + match &s.backend {
                        BackendConfig::Image(image) if image.borrowed() => 0,
                        BackendConfig::Image(image) => (image.frames * s.max_payload_bytes) as u64,
                        _ => s.max_payload_bytes as u64,
                    }
                    + 3 * 1024 * 1024
            })
            .sum::<u64>()
            + ((d.sealed_limit() + 1) * r.commit_messages * 256
                + (r.queue_capacity + r.loss_queue_capacity) * 256) as u64;
        ensure!(
            estimated_local_bytes <= r.memory_budget_bytes,
            "live buffer estimate exceeds memory budget"
        );
        Ok(Self {
            settings,
            sources,
            estimated_local_bytes,
            max_wire_message_bytes,
        })
    }
}
