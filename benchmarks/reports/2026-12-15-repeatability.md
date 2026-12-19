# T3: how much do two 4 MiB runs differ?

Keep the 4 MiB default. Even with identical read layouts, the slower
concurrent PUT p99 was **2.040×** the faster one in one matched pair.
The median larger/smaller ratio across three pairs was **1.319×**.
This is a repeatability check, not a comparison against 1 MiB.

## Method

Run the [A/A control](../range-ab.md#repeatability-control) in order,
indices 6–11. Each fresh cluster used three durable storage processes
(EC 2+1), a controller and private single-process FoundationDB on one
Linux VM, two anonymous gateways on a second VM, and arcabench on a
third. Metrics used SSH forwarding; S3 traffic went directly to the
gateways. These are virtual machines, not independent physical hosts.

Build: `d41c7dd3` plus the in-development retained-prefetch prototype
and anonymous operation-label fix, release profile with FDB. SHA-256:

- arca-lake: `062bad55179fe1c2d49aaf82778da743f56832261d357e691633d245a6ad1ddc`
- arcabench: `bc2d75afbb15ba10417f9ea2cc1edc25ff2195664eb8f8efd53eb2f1ee7b7706`

An initial setup stopped before the control burst: anonymous requests
were labelled `unknown`, so the required PutObject count was missing.
After fixing the gateway, restart the entire schedule on fresh clusters.
All six [saved trials](../linux/results/t3-repeat/) passed the scheduled
request, placement, byte, trace and overlap checks. Each uploaded both
layouts but read only the 4 MiB source: 128 full GETs and 6,144 ranges
per trial, with 256 standalone and 256 concurrent 8 MiB PUTs.

## Results

| Index | Seed | Full GET MiB/s | Standalone PUT p99 ms | Concurrent PUT p99 ms | Range GET p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 6 | 1 | 347.74 | 187.03 | 187.03 | 22.03 |
| 7 | 1 | 342.54 | 183.36 | 381.52 | 20.76 |
| 8 | 2 | 371.09 | 169.40 | 187.03 | 19.57 |
| 9 | 2 | 309.13 | 179.77 | 194.58 | 23.85 |
| 10 | 3 | 370.64 | 251.71 | 176.24 | 23.38 |
| 11 | 3 | 345.16 | 176.24 | 232.55 | 20.36 |

Within each pair amplification was identical. The median larger/smaller
ratios were 1.074 for full throughput, 1.061 for standalone PUT p99 and
1.149 for range GET p99. In 6/7 the standalone p99 differed by just 2%,
so a stable standalone control alone cannot establish a stable concurrent
tail. Full throughput fell and concurrent PUT p99 rose in the second run
of every pair. Three pairs cannot establish why. Next compare both
layouts [within a cluster](../range-ab.md#within-cluster-crossover),
retaining both orders and reporting period effects separately.

Reproduce from `benchmarks/linux` with Bash:

```bash
for view in repeatability control-spread order-ratios; do
  python3 -I range_ab.py "$view" results/t3-repeat/repeat-{6..11}.json
done
```
