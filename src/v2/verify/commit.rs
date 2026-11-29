use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

use super::open;
use crate::v2::integrity::CommitLine;
use crate::verify::Ranges;

pub(in crate::v2) fn read_line<T: for<'a> Deserialize<'a>>(
    input: &mut impl BufRead,
    buffer: &mut Vec<u8>,
    limit: u64,
) -> Result<Option<T>> {
    buffer.clear();
    if input.take(limit + 1).read_until(b'\n', buffer)? == 0 {
        return Ok(None);
    }
    ensure!(
        buffer.len() as u64 <= limit && buffer.ends_with(b"\n"),
        "invalid or truncated JSONL line"
    );
    Ok(Some(serde_json::from_slice(buffer)?))
}

struct DeclaredGroup {
    end: u64,
    count: u64,
    matched: u64,
    prefix_crc32: Option<u32>,
    ranges: Vec<Ranges>,
}

pub(in crate::v2) struct CommitScan<'a> {
    file: BufReader<File>,
    buffer: Vec<u8>,
    lookahead: Option<CommitLine>,
    current: Option<DeclaredGroup>,
    source_bounds: &'a [u64],
    line_limit: u64,
    max_messages: u64,
    require_prefix_crc: bool,
    pub(in crate::v2) groups: u64,
    last_end: u64,
    last_sync: u64,
    final_group: bool,
}

impl<'a> CommitScan<'a> {
    pub(in crate::v2) fn new(
        path: &Path,
        source_bounds: &'a [u64],
        max_messages: u64,
        require_prefix_crc: bool,
        line_limit: u64,
    ) -> Result<Self> {
        let mut scan = Self {
            file: open(path)?,
            buffer: Vec::with_capacity(512),
            lookahead: None,
            current: None,
            source_bounds,
            line_limit,
            max_messages,
            require_prefix_crc,
            groups: 0,
            last_end: 0,
            last_sync: 0,
            final_group: false,
        };
        scan.load()?;
        Ok(scan)
    }

    pub(in crate::v2) fn start_record(
        &mut self,
        start: u64,
        end: u64,
        crc: &crc32fast::Hasher,
    ) -> Result<()> {
        while let Some(group) = &self.current {
            if start < group.end {
                break;
            }
            ensure!(
                group
                    .prefix_crc32
                    .is_none_or(|expected| expected == crc.clone().finalize()),
                "commit prefix CRC mismatch"
            );
            self.load()?;
        }
        if let Some(group) = &self.current {
            ensure!(end <= group.end, "commit offset splits an MCAP record");
        }
        Ok(())
    }

    pub(in crate::v2) fn ends_nonfinal_group(&self, offset: u64) -> bool {
        !self.final_group
            && self
                .current
                .as_ref()
                .is_some_and(|group| group.end == offset)
    }

    fn load(&mut self) -> Result<()> {
        if let Some(group) = &self.current {
            ensure!(
                group.matched == group.count,
                "commit group member count disagrees with MCAP"
            );
        }
        let header = match self.lookahead.take() {
            Some(header) => Some(header),
            None => read_line(&mut self.file, &mut self.buffer, self.line_limit)?,
        };
        let Some(header) = header else {
            self.current = None;
            return Ok(());
        };
        let CommitLine::Group {
            group_id,
            start_offset,
            end_offset,
            message_count,
            synced_at_ns,
            finalized,
            prefix_crc32,
        } = header
        else {
            bail!("commit group header is missing");
        };
        ensure!(
            !self.require_prefix_crc || prefix_crc32.is_some(),
            "missing commit prefix CRC"
        );
        ensure!(
            !self.final_group
                && group_id == self.groups
                && start_offset == self.last_end
                && end_offset > start_offset
                && synced_at_ns >= self.last_sync
                && message_count <= self.max_messages
                && (message_count != 0 || finalized),
            "invalid commit group ID, offset, count or timing"
        );
        let mut ranges: Vec<_> = self
            .source_bounds
            .iter()
            .map(|_| Ranges::default())
            .collect();
        let mut declared = 0_u64;
        loop {
            let entry: Option<CommitLine> =
                read_line(&mut self.file, &mut self.buffer, self.line_limit)?;
            match entry {
                Some(CommitLine::Frames {
                    group_id: entry_id,
                    span,
                }) => {
                    ensure!(
                        entry_id == group_id,
                        "frame span references a different commit group"
                    );
                    let index = usize::from(span.stream);
                    ensure!(
                        span.start < span.end
                            && self
                                .source_bounds
                                .get(index)
                                .is_some_and(|limit| span.end <= *limit),
                        "span outside expected IDs"
                    );
                    ensure!(
                        ranges[index].insert(span.start, span.end) == 0,
                        "duplicate commit membership in group"
                    );
                    declared = declared
                        .checked_add(span.count())
                        .context("commit frame count overflow")?;
                    ensure!(
                        declared <= message_count,
                        "commit spans exceed the group message count"
                    );
                }
                other => {
                    self.lookahead = other;
                    break;
                }
            }
        }
        ensure!(
            declared == message_count,
            "commit span count is inconsistent"
        );
        self.current = Some(DeclaredGroup {
            end: end_offset,
            count: message_count,
            matched: 0,
            prefix_crc32,
            ranges,
        });
        self.groups += 1;
        self.last_end = end_offset;
        self.last_sync = synced_at_ns;
        self.final_group = finalized;
        Ok(())
    }

    pub(in crate::v2) fn frame(&mut self, stream: usize, sequence: u64) -> Result<bool> {
        if let Some(group) = &mut self.current {
            ensure!(
                group.ranges[stream].contains(sequence),
                "MCAP message is absent from its committed group"
            );
            group.matched += 1;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(in crate::v2) fn finish(&mut self, position: u64, crc: &crc32fast::Hasher) -> Result<()> {
        self.start_record(position, position, crc)?;
        ensure!(
            self.current.is_none() && self.final_group && self.last_end == position,
            "commit ledger does not cover the finalized MCAP file"
        );
        Ok(())
    }
}
