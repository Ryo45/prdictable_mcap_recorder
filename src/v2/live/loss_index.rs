use std::fs::File;
use std::io::BufReader;
use std::os::unix::fs::FileExt;
use std::path::Path;

use anyhow::{Context, Result, ensure};

use crate::v2::{integrity::Loss, verify::commit::read_line};

const PAGE_BYTES: usize = 4096;
const PAGE_BITS: u64 = PAGE_BYTES as u64 * 8;

#[derive(Default)]
struct Stream {
    base: u64,
    cached_page: Option<u64>,
    cache: Option<Box<[u8; PAGE_BYTES]>>,
    pub before: u64,
    pub after: u64,
}

pub(super) struct LossIndex {
    scratch: Option<File>,
    streams: Vec<Stream>,
}

impl LossIndex {
    pub fn read(path: &Path, bounds: &[u64]) -> Result<Self> {
        let mut streams = Vec::new();
        let mut size = 0;
        for &bound in bounds {
            streams.push(Stream {
                base: size,
                ..Default::default()
            });
            size += bound.div_ceil(PAGE_BITS) * PAGE_BYTES as u64;
        }
        let input = File::open(path)?;
        ensure!(
            input.metadata()?.is_file(),
            "expected a regular loss ledger"
        );
        let mut input = BufReader::new(input);
        let mut scratch = None;
        let mut line = Vec::new();
        let mut page = [0; PAGE_BYTES];
        while let Some(loss) = read_line::<Loss>(&mut input, &mut line, 512)? {
            let stream = usize::from(loss.span.stream);
            ensure!(
                loss.span.start < loss.span.end
                    && bounds.get(stream).is_some_and(|end| loss.span.end <= *end)
                    && loss.reason.valid(loss.layer, loss.accepted)
                    && !loss.reason.uncertain(),
                "invalid live loss"
            );
            if scratch.is_none() {
                let file = tempfile::tempfile().context("create live verification loss index")?;
                file.set_len(size)?;
                scratch = Some(file);
            }
            let file = scratch.as_ref().unwrap();
            let indexed = &mut streams[stream];
            let mut start = loss.span.start;
            while start < loss.span.end {
                let page_number = start / PAGE_BITS;
                let offset = indexed.base + page_number * PAGE_BYTES as u64;
                let end = loss.span.end.min((page_number + 1) * PAGE_BITS);
                file.read_exact_at(&mut page, offset)?;
                let mut bit = start % PAGE_BITS;
                let top = bit + end - start;
                while bit < top {
                    let available = (8 - bit % 8).min(top - bit);
                    let mask = (((1_u16 << available) - 1) << (bit % 8)) as u8;
                    let byte = &mut page[(bit / 8) as usize];
                    ensure!(
                        *byte & mask == 0,
                        "overlapping live losses on stream {stream}"
                    );
                    *byte |= mask;
                    bit += available;
                }
                file.write_all_at(&page, offset)?;
                start = end;
            }
            let count = if loss.accepted {
                &mut indexed.after
            } else {
                &mut indexed.before
            };
            *count += loss.span.count();
        }
        Ok(Self { scratch, streams })
    }

    pub fn contains(&mut self, stream: usize, sequence: u64) -> Result<bool> {
        let stream = &mut self.streams[stream];
        if stream.before + stream.after == 0 {
            return Ok(false);
        }
        let page_number = sequence / PAGE_BITS;
        let page = stream
            .cache
            .get_or_insert_with(|| Box::new([0; PAGE_BYTES]));
        if stream.cached_page != Some(page_number) {
            self.scratch
                .as_ref()
                .unwrap()
                .read_exact_at(&mut **page, stream.base + page_number * PAGE_BYTES as u64)?;
            stream.cached_page = Some(page_number);
        }
        let bit = sequence % PAGE_BITS;
        Ok(page[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }

    pub fn counts(&self, stream: usize) -> (u64, u64) {
        let stream = &self.streams[stream];
        (stream.before, stream.after)
    }
}
