//! A finite sequence of verified reads. Parse the entire trace before
//! issuing a request: a bad row must not leave the cache partially warm.

use super::{Args, TOMB, Workload, size_of};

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
