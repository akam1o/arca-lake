//! A finite sequence of verified reads. Parse the entire trace before
//! issuing a request: a bad row must not leave the cache partially warm.

use super::{Args, TOMB, Workload, size_of};
use std::sync::atomic::{AtomicU64, Ordering};

/// A zero-compute consumer takes batches in trace order. Workers can
/// finish in any order, so retain the last completion of each batch.
pub(super) struct Batches {
    pub start: std::sync::OnceLock<std::time::Instant>,
    size: usize,
    last: Vec<AtomicU64>,
}

impl Batches {
    pub fn new(rows: usize, size: usize) -> Self {
        Self {
            start: std::sync::OnceLock::new(),
            size,
            last: (0..rows.div_ceil(size))
                .map(|_| AtomicU64::new(0))
                .collect(),
        }
    }

    pub fn complete(&self, row: usize) {
        self.record(row, super::elapsed_us(*self.start.get().unwrap()));
    }

    fn record(&self, row: usize, us: u64) {
        self.last[row / self.size].fetch_max(us, Ordering::Relaxed);
    }

    pub fn report(&self) -> serde_json::Value {
        let first = self.last[0].load(Ordering::Relaxed);
        let mut ready = first;
        let mut waits = super::Hist::default();
        let mut stalled = 0usize;
        for batch in &self.last[1..] {
            let next = ready.max(batch.load(Ordering::Relaxed));
            waits.add(next - ready);
            stalled += usize::from(next > ready);
            ready = next;
        }
        // Hist's first bucket combines 0 and 1 µs. Preserve exact zero
        // when the nearest-rank p99 falls among already-ready batches.
        let p99 = (waits.n > 0).then(|| {
            if stalled as u64 <= waits.n / 100 {
                0.0
            } else {
                waits.pct_ms(0.99)
            }
        });
        serde_json::json!({
            "batch_reads": self.size, "batches": self.last.len(),
            "first_batch_us": first, "waits": waits.n, "positive_waits": stalled,
            "wait_total_us": waits.sum_us, "wait_max_us": waits.max_us,
            "wait_p99_ms": p99,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Read {
    pub index: u64,
    pub range: Option<(u64, u64)>,
}

pub(super) fn load(args: &Args) -> Result<Option<Vec<Read>>, String> {
    let Some(path) = &args.get_trace else {
        return Ok(None);
    };
    let input = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    parse(args, &input).map(Some)
}

fn parse(args: &Args, input: &str) -> Result<Vec<Read>, String> {
    if args.workload != Workload::Get
        || args.duration_secs != 0
        || args.warmup_secs != 0
        || args.range_bytes != 0
        || args.state_file.is_some()
        || args.allow_missing
        || args.verify_every != 1
        || !(1..TOMB).contains(&args.base_version)
    {
        return Err(
            "requires one-pass get with a known base version, full verification, \
                    no warmup, --range-bytes, --allow-missing or --state-file"
                .into(),
        );
    }
    let mut reads = Vec::new();
    for (line, text) in input.lines().enumerate() {
        let text = text.split('#').next().unwrap_or_default().trim();
        if text.is_empty() {
            continue;
        }
        let invalid = || {
            format!(
                "line {}: expected INDEX [OFFSET LENGTH] within the object set",
                line + 1
            )
        };
        let mut fields = text.split_ascii_whitespace();
        let index: u64 = fields
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid)?;
        if index < args.first || index - args.first >= args.objects {
            return Err(invalid());
        }
        let range = if let Some(offset) = fields.next() {
            let first: u64 = offset.parse().map_err(|_| invalid())?;
            let len: u64 = fields
                .next()
                .and_then(|s| s.parse().ok())
                .ok_or_else(invalid)?;
            let end = first.checked_add(len).ok_or_else(invalid)?;
            if len == 0 || end > size_of(args, index, args.base_version) || fields.next().is_some()
            {
                return Err(invalid());
            }
            Some((first, end - 1))
        } else {
            None
        };
        reads.push(Read { index, range });
    }
    if reads.is_empty() {
        return Err("empty trace".into());
    }
    Ok(reads)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn args() -> Args {
        Args::parse_from([
            "arcabench",
            "--endpoint",
            "http://localhost",
            "--workload",
            "get",
            "--first",
            "5",
            "--objects",
            "2",
            "--size",
            "16",
        ])
    }

    #[test]
    fn ordered_reader_waits_for_stragglers_and_includes_short_tail() {
        let batches = Batches::new(5, 2);
        for (row, us) in [(1, 12), (0, 7), (2, 8), (3, 11), (4, 20)] {
            batches.record(row, us);
        }
        let report = batches.report();
        assert_eq!(report["first_batch_us"], 12);
        assert_eq!(report["waits"], 2);
        assert_eq!(report["positive_waits"], 1);
        assert_eq!(report["wait_total_us"], 8);
        assert_eq!(report["wait_max_us"], 8);
        let single = Batches::new(1, 4);
        single.record(0, 55);
        assert!(single.report()["wait_p99_ms"].is_null());
    }

    #[test]
    fn straggler_can_leave_exactly_ninety_nine_percent_ready() {
        let batches = Batches::new(101, 1);
        batches.record(0, 100);
        for row in 1..100 {
            batches.record(row, 50);
        }
        batches.record(100, 150);
        let report = batches.report();
        assert_eq!(report["wait_p99_ms"], 0.0);
        assert_eq!(report["wait_max_us"], 50);
        assert_eq!(report["positive_waits"], 1);
        batches.record(99, 125);
        assert_eq!(batches.report()["wait_p99_ms"], 0.025);
    }

    #[test]
    fn retains_order_repeats_and_inclusive_end() {
        let reads = parse(&args(), "# cold\n6 12 4\n5\n6 12 4 # warm\n").unwrap();
        assert_eq!(reads.len(), 3);
        assert_eq!(
            reads[0],
            Read {
                index: 6,
                range: Some((12, 15))
            }
        );
        assert_eq!(
            reads[1],
            Read {
                index: 5,
                range: None
            }
        );
        assert_eq!(reads[2], reads[0]);
    }

    #[test]
    fn rejects_bad_entries_and_ambiguous_modes() {
        let mut a = args();
        for bad in [
            "# empty",
            "4",
            "7",
            "5 0",
            "6 15 2",
            "5 1 0",
            "5 0 1 2",
            "5 18446744073709551615 1",
        ] {
            assert!(parse(&a, bad).is_err(), "{bad}");
        }
        a.duration_secs = 1;
        assert!(parse(&a, "5").is_err());
        a.duration_secs = 0;
        a.workload = Workload::Put;
        assert!(parse(&a, "5").is_err());
    }
}
