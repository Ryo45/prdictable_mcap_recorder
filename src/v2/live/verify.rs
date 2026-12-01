use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use mcap::records::{Record, op};
use serde::Deserialize;

use super::{codec, config::MAX_COMMIT_MESSAGES, loss_index::LossIndex};
use crate::{
    report::Outputs,
    v2::{
        layout::LIVE_PROFILE, metrics::SourceCounts, record::commit_path,
        verify::commit::CommitScan,
    },
};

const MAX_SUMMARY: usize = 2 * 1024 * 1024;
const MAX_METADATA_RECORD: usize = 2 * 1024 * 1024;
const MAX_MESSAGE_RECORD: usize = 16 * 1024 * 1024 + 128 * 1024;

#[derive(Deserialize)]
struct Summary {
    live_version: u32,
    ok: bool,
    loss_log_synced: bool,
    session_epoch: u64,
    writer: Writer,
    durability: Durability,
    sources: Vec<Source>,
}

#[derive(Deserialize)]
struct Writer {
    final_sync: bool,
    groups: Option<u64>,
}

#[derive(Deserialize)]
struct Durability {
    journal_synced: bool,
}

#[derive(Deserialize)]
struct Source {
    id: String,
    source_kind: String,
    counts: SourceCounts,
}

struct Channel {
    source: usize,
    encoding: String,
    max_payload_bytes: usize,
    transform_id: Option<u8>,
    image_crc32: Vec<u32>,
}

#[derive(Default)]
struct Observed {
    previous: Option<(u64, u64)>,
    written: u64,
}

pub(super) fn run(input: &Path) -> Result<()> {
    let outputs = Outputs::new(input)?;
    let summary_file = regular_file(&outputs.summary)?;
    let mut summary_bytes = Vec::new();
    summary_file
        .take(MAX_SUMMARY as u64 + 1)
        .read_to_end(&mut summary_bytes)?;
    ensure!(
        summary_bytes.len() <= MAX_SUMMARY,
        "live summary exceeds its size limit"
    );
    let summary: Summary = serde_json::from_slice(&summary_bytes)?;
    ensure!(
        summary.live_version == 1
            && summary.ok
            && summary.loss_log_synced
            && summary.writer.final_sync
            && summary.durability.journal_synced,
        "live summary does not certify clean shutdown"
    );
    ensure!(
        (1..=32).contains(&summary.sources.len()),
        "invalid live source count"
    );
    let bounds: Vec<_> = summary
        .sources
        .iter()
        .map(|source| source.counts.generated)
        .collect();
    ensure!(
        bounds.iter().all(|bound| *bound <= u64::from(u32::MAX) + 1),
        "invalid live sequence bounds"
    );

    let mut losses = LossIndex::read(&outputs.losses, &bounds)?;
    let mut commits = CommitScan::new(
        &commit_path(input)?,
        &bounds,
        MAX_COMMIT_MESSAGES as u64,
        true,
        512,
    )?;
    let observed = verify_mcap(input, &summary, &mut commits, &mut losses)?;
    ensure!(
        summary
            .writer
            .groups
            .is_none_or(|count| count == commits.groups),
        "commit group count mismatch"
    );
    let mut committed = 0;
    let mut known_loss = 0;
    for (index, (source, actual)) in summary.sources.iter().zip(observed).enumerate() {
        let (before, after) = losses.counts(index);
        let counts = &source.counts;
        // The MCAP sequences are strictly increasing per source, and the loss
        // index rejects every duplicate or intersection. Equal cardinality
        // within [0, generated) therefore proves coverage of the whole range.
        ensure!(
            counts.generated == actual.written + before + after,
            "gap in live sequence coverage on stream {index}"
        );
        ensure!(
            counts.committed == actual.written
                && counts.written == actual.written
                && counts.unknown == 0
                && counts.before_accept_loss == before
                && counts.after_accept_loss == after
                && counts.accepted == actual.written + after,
            "live counters do not reconcile"
        );
        committed += actual.written;
        known_loss += before + after;
    }
    println!(
        "{}",
        serde_json::json!({"ok":true,"committed":committed,"known_loss":known_loss,
        "source_count":summary.sources.len()})
    );
    Ok(())
}

fn regular_file(path: &Path) -> Result<File> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    ensure!(
        file.metadata()?.is_file(),
        "expected regular file {}",
        path.display()
    );
    Ok(file)
}

fn verify_mcap(
    path: &Path,
    summary: &Summary,
    commits: &mut CommitScan<'_>,
    losses: &mut LossIndex,
) -> Result<Vec<Observed>> {
    let mut input = BufReader::with_capacity(64 * 1024, regular_file(path)?);
    let mut magic = [0; 8];
    input.read_exact(&mut magic)?;
    ensure!(magic == mcap::MAGIC, "missing leading MCAP magic");
    let mut crc = crc32fast::Hasher::new();
    crc.update(&magic);
    let mut position = magic.len() as u64;
    let mut body = Vec::new();
    let mut schemas = HashMap::new();
    let mut channels = HashMap::<u16, Channel>::new();
    let mut registered = HashSet::new();
    let mut observed: Vec<_> = summary
        .sources
        .iter()
        .map(|_| Observed::default())
        .collect();
    let mut saw_header = false;
    let mut saw_message = false;
    let mut saw_data_end = false;

    loop {
        let mut prefix = [0; 9];
        input
            .read_exact(&mut prefix)
            .context("truncated MCAP record header")?;
        let opcode = prefix[0];
        let limit = match opcode {
            op::HEADER | op::SCHEMA | op::CHANNEL => MAX_METADATA_RECORD,
            op::MESSAGE => MAX_MESSAGE_RECORD,
            op::DATA_END => 4,
            op::FOOTER => 20,
            _ => anyhow::bail!("unsupported MCAP opcode {opcode:#04x}"),
        };
        let length = usize::try_from(u64::from_le_bytes(prefix[1..].try_into()?))?;
        ensure!(length <= limit, "live record exceeds its size bound");
        let end = position
            .checked_add(9 + length as u64)
            .context("record offset overflow")?;
        commits.start_record(position, end, &crc)?;
        ensure!(
            opcode == op::MESSAGE || !commits.ends_nonfinal_group(end),
            "commit boundary does not match message records"
        );
        body.resize(length, 0);
        input
            .read_exact(&mut body)
            .context("truncated MCAP record body")?;

        match mcap::parse_record(opcode, &body)? {
            Record::Header(header) if position == 8 => {
                ensure!(header.profile == LIVE_PROFILE, "expected live MCAP profile");
                saw_header = true;
            }
            Record::Schema { header, data } if saw_header && !saw_message && !saw_data_end => {
                ensure!(
                    header.id != 0
                        && !data.is_empty()
                        && schemas.len() < summary.sources.len()
                        && schemas
                            .insert(header.id, (header, data.into_owned()))
                            .is_none(),
                    "duplicate or invalid schema"
                );
            }
            Record::Channel(channel) if saw_header && !saw_message && !saw_data_end => {
                let schema = schemas
                    .get(&channel.schema_id)
                    .context("unknown channel schema")?;
                let registration = verify_channel(&channel, schema, summary)?;
                ensure!(
                    channel.id != 0
                        && registered.insert(registration.source)
                        && channels.insert(channel.id, registration).is_none(),
                    "duplicate live channel"
                );
            }
            Record::Message { header, data } if saw_header && !saw_data_end => {
                saw_message = true;
                let channel = channels
                    .get(&header.channel_id)
                    .context("unknown channel")?;
                let source = channel.source;
                let sequence = u64::from(header.sequence);
                let sample = &mut observed[source];
                ensure!(
                    sequence < summary.sources[source].counts.generated
                        && sample
                            .previous
                            .is_none_or(|(seq, time)| sequence > seq && header.log_time >= time),
                    "live per-source sequence/timestamp order mismatch on stream {source}"
                );
                ensure!(
                    header.log_time >= summary.session_epoch
                        && (channel.encoding == "cdr" || header.log_time == header.publish_time),
                    "invalid live timestamp"
                );
                ensure!(
                    !losses.contains(source, sequence)?,
                    "live loss overlaps recorded sequence"
                );
                let decoded = codec::decode(&channel.encoding, &data, channel.max_payload_bytes)
                    .with_context(|| {
                        format!("invalid payload on stream {source}, sequence {sequence}")
                    })?;
                if !channel.image_crc32.is_empty() {
                    let index = u32::from_le_bytes(data[8..12].try_into()?) as usize;
                    ensure!(
                        index as u64 == sequence % channel.image_crc32.len() as u64
                            && channel.image_crc32[index] == crc32fast::hash(&decoded),
                        "prefilled image mismatch on stream {source}, sequence {sequence}"
                    );
                }
                ensure!(
                    channel
                        .transform_id
                        .is_none_or(|id| data.get(1) == Some(&id)),
                    "live transform disagrees with channel metadata"
                );
                ensure!(
                    commits.frame(source, sequence)?,
                    "missing commit evidence for live message"
                );
                sample.previous = Some((sequence, header.log_time));
                sample.written += 1;
            }
            Record::DataEnd(data_end) if saw_header && !saw_data_end => {
                ensure!(
                    length == 4 && data_end.data_section_crc == crc.clone().finalize(),
                    "invalid data section CRC"
                );
                saw_data_end = true;
            }
            Record::Footer(footer) if saw_data_end => {
                ensure!(
                    length == 20 && footer.summary_start == 0 && footer.summary_offset_start == 0,
                    "invalid live footer"
                );
                let mut footer_crc = crc32fast::Hasher::new();
                footer_crc.update(&prefix);
                footer_crc.update(&body[..16]);
                ensure!(
                    footer.summary_crc == footer_crc.finalize(),
                    "invalid footer CRC"
                );
                input.read_exact(&mut magic)?;
                ensure!(
                    magic == mcap::MAGIC && input.read(&mut [0])? == 0,
                    "invalid live MCAP tail"
                );
                ensure!(
                    channels.len() == summary.sources.len(),
                    "live channel count mismatch"
                );
                crc.update(&prefix);
                crc.update(&body);
                crc.update(&magic);
                commits.finish(end.checked_add(8).context("final offset overflow")?, &crc)?;
                return Ok(observed);
            }
            _ => anyhow::bail!("unexpected MCAP record {opcode:#04x} at offset {position}"),
        }
        crc.update(&prefix);
        crc.update(&body);
        position = end;
    }
}

fn verify_channel(
    channel: &mcap::records::Channel,
    schema: &(mcap::records::SchemaHeader, Vec<u8>),
    summary: &Summary,
) -> Result<Channel> {
    let metadata = &channel.metadata;
    let source: usize = metadata
        .get("stream_id")
        .context("missing stream")?
        .parse()?;
    let expected = summary.sources.get(source).context("bad channel stream")?;
    ensure!(
        metadata.get("source_id") == Some(&expected.id)
            && metadata.get("source_kind") == Some(&expected.source_kind)
            && metadata.get("session_epoch") == Some(&summary.session_epoch.to_string()),
        "live channel mismatch"
    );
    let max_payload_bytes: usize = metadata
        .get("max_payload_bytes")
        .context("missing payload bound")?
        .parse()?;
    let encoding = channel.message_encoding.as_str();
    let max_allowed = match (expected.source_kind.as_str(), encoding) {
        ("udp", codec::UDP_ENCODING) => 65_535,
        ("socketcan", codec::CAN_ENCODING) => 64,
        ("ros2", "cdr") => 16 * 1024 * 1024,
        ("image", codec::IMAGE_ENCODING) => 16 * 1024 * 1024,
        _ => anyhow::bail!("source kind and message encoding disagree"),
    };
    ensure!(
        (1..=max_allowed).contains(&max_payload_bytes),
        "invalid live channel payload bound"
    );
    let transform_id = match (encoding, metadata.get("transform").map(String::as_str)) {
        (_, None) | ("cdr", Some("identity:1")) => None,
        (_, Some("identity:1")) => Some(0),
        (
            codec::UDP_ENCODING | codec::CAN_ENCODING | codec::IMAGE_ENCODING,
            Some("zstd:1:level=1"),
        ) => Some(1),
        _ => anyhow::bail!("invalid transform metadata for channel encoding"),
    };
    let mut image_crc32 = Vec::new();
    if encoding == codec::IMAGE_ENCODING {
        let width: usize = metadata
            .get("image_width")
            .context("missing image width")?
            .parse()?;
        let height: usize = metadata
            .get("image_height")
            .context("missing image height")?
            .parse()?;
        let pixels = width.checked_mul(height);
        match metadata.get("image_format").map(String::as_str) {
            Some("rgb8") => ensure!(
                pixels.and_then(|p| p.checked_mul(3)) == Some(max_payload_bytes),
                "invalid RGB8 dimensions"
            ),
            Some("mono8") => ensure!(
                pixels == Some(max_payload_bytes),
                "invalid Mono8 dimensions"
            ),
            Some("bytes") => ensure!(width == 0 && height == 0, "invalid opaque image dimensions"),
            _ => anyhow::bail!("unknown image format"),
        }
        image_crc32 = serde_json::from_str(
            metadata
                .get("image_crc32")
                .context("missing prefill image hashes")?,
        )?;
        ensure!(
            (1..=64).contains(&image_crc32.len())
                && transform_id.is_some()
                && channel.topic == format!("/image/{}", expected.id),
            "invalid image registration"
        );
    }
    codec::validate_schema(encoding, &schema.0.encoding, &schema.1)?;
    Ok(Channel {
        source,
        encoding: channel.message_encoding.clone(),
        max_payload_bytes,
        transform_id,
        image_crc32,
    })
}
