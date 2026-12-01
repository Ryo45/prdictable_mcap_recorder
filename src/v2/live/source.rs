use std::{collections::BTreeMap, os::fd::RawFd};

use anyhow::Result;

use super::{
    codec::{self, Metadata},
    config::{BackendConfig, SourceConfig},
    network, ros,
    transform::Transform,
};
use crate::v2::layout::ChannelRegistration;
use crate::v2::pool::Pool;

/// One reader owns the descriptor and fills its caller's bounded receive buffer.
pub(super) trait SourceBackend: Send {
    fn descriptor(&self) -> RawFd;
    fn receive(&mut self, bytes: &mut [u8]) -> Result<Option<Receipt>>;
    // The caller must keep the same destination while a payload spans reads.
    fn has_partial_payload(&self) -> bool {
        false
    }
    fn usage(&self) -> Option<BackendUsage> {
        None
    }
}

#[derive(serde::Serialize)]
pub(super) struct BackendUsage {
    pub cpu_ns_estimate: Option<u64>,
    pub peak_rss_bytes: Option<u64>,
}

pub(super) struct Receipt {
    pub metadata: Metadata,
    pub length: usize,
    pub truncated: bool,
    pub drops: Option<u32>,
    pub source_unix_ns: Option<u64>,
}

pub(super) enum Input {
    Network(Box<dyn SourceBackend>),
    Images(super::direct::Images),
}

pub(super) fn open(
    source: &SourceConfig,
    stream: usize,
    epoch: u64,
    pool: &Pool,
    seed: u64,
) -> Result<(Input, ChannelRegistration)> {
    let transform = match source.transform {
        Transform::Identity => "identity:1",
        Transform::Zstd => "zstd:1:level=1",
    };
    let mut metadata = BTreeMap::from([
        ("stream_id".into(), stream.to_string()),
        ("source_id".into(), source.id.clone()),
        ("session_epoch".into(), epoch.to_string()),
        ("source_kind".into(), source.backend.name().into()),
        (
            "max_payload_bytes".into(),
            source.max_payload_bytes.to_string(),
        ),
        (
            "clock_domain".into(),
            "recorder_monotonic_anchored_to_unix_ns".into(),
        ),
        ("publish_time_origin".into(), "receive_time_fallback".into()),
        ("sequence_origin".into(), "recorder_observed".into()),
        ("transform".into(), transform.into()),
    ]);
    match &source.backend {
        BackendConfig::Image(config) => {
            let images = super::direct::Images::prepare(
                config,
                pool,
                source.max_payload_bytes,
                stream,
                seed,
            )?;
            metadata.insert("image_width".into(), config.width.to_string());
            metadata.insert("image_height".into(), config.height.to_string());
            metadata.insert("image_format".into(), config.format().into());
            metadata.insert("image_crc32".into(), serde_json::to_string(&images.hashes)?);
            Ok((
                Input::Images(images),
                ChannelRegistration {
                    topic: format!("/image/{}", source.id),
                    schema_name: "recorder.PrefilledImageV1".into(),
                    schema_encoding: codec::BINARY_SCHEMA_ENCODING.into(),
                    schema: codec::IMAGE_SCHEMA.to_vec(),
                    encoding: codec::IMAGE_ENCODING.into(),
                    metadata,
                },
            ))
        }
        BackendConfig::Udp { bind } => Ok((
            Input::Network(Box::new(network::Udp::open(*bind)?)),
            ChannelRegistration {
                topic: format!("/udp/{}", source.id),
                schema_name: "recorder.UdpDatagramV1".into(),
                schema_encoding: codec::BINARY_SCHEMA_ENCODING.into(),
                schema: codec::UDP_SCHEMA.to_vec(),
                encoding: codec::UDP_ENCODING.into(),
                metadata,
            },
        )),
        BackendConfig::SocketCan {
            interface,
            enable_fd,
            error_frames,
        } => {
            metadata.insert("interface".into(), interface.clone());
            Ok((
                Input::Network(Box::new(network::Can::open(
                    interface,
                    *enable_fd,
                    *error_frames,
                )?)),
                ChannelRegistration {
                    topic: format!("/socketcan/{}", source.id),
                    schema_name: "recorder.SocketCanV1".into(),
                    schema_encoding: codec::BINARY_SCHEMA_ENCODING.into(),
                    schema: codec::CAN_SCHEMA.to_vec(),
                    encoding: codec::CAN_ENCODING.into(),
                    metadata,
                },
            ))
        }
        BackendConfig::Ros2 {
            topic,
            message_type,
            qos,
            bridge,
        } => {
            let (backend, schema) =
                ros::Ros::open(bridge, topic, message_type, qos, source.max_payload_bytes)?;
            metadata.insert("qos".into(), qos.clone());
            metadata.insert(
                "publish_time_origin".into(),
                "dds_source_timestamp_or_receive_time".into(),
            );
            metadata.insert(
                "schema_origin".into(),
                "installed_ros2_msg_definitions".into(),
            );
            Ok((
                Input::Network(Box::new(backend)),
                ChannelRegistration {
                    topic: topic.clone(),
                    schema_name: message_type.clone(),
                    schema_encoding: "ros2msg".into(),
                    schema,
                    encoding: "cdr".into(),
                    metadata,
                },
            ))
        }
    }
}
