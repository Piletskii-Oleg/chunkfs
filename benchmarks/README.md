# QuickCDC experiment

Source: Xu and Zhang, QuickCDC (2021), DOI [10.1109/ISPA-BDCloud-SocialCom-SustainCom52081.2021.00049](https://doi.org/10.1109/ISPA-BDCloud-SocialCom-SustainCom52081.2021.00049).
The full paper was checked: Algorithm 1, two front/end indexes, minimum skipping,
dynamic masks, and the 48-byte Rabin window. The fingerprint uses the standard
restic degree-53 polynomial. Sparse bounded indexes and deferred ChunkFS tails
are implementation adaptations; feature matches predict boundaries, not equal contents.

## Method

- 2026-12-29; Intel i5-1135G7, Rust 1.98.0, release build, affinity CPU 0,1 (2/8 logical CPUs).
- Seed 42; three samples per row, fresh chunker/history, median elapsed time.
- Only chunking is timed; setup, file I/O, allocation of the output vector,
  content-equality deduplication and statistics are outside the timer.
- Synthetic inputs: 4 MiB each; 16 KiB generation blocks, 50% intentional copies
  from uniformly chosen previous blocks, selected by seed.
  Repetitive blocks contain a 64-byte motif.
- Real input: the [conference PDF](https://www.cloud-conf.net/ispa2021/proc/pdfs/ISPA-BDCloud-SocialCom-SustainCom2021-3mkuIWCJVSdKJpBYM7KEKW/264600a288/264600a288.pdf), 1,047,066 bytes;
  SHA-256 `0b82d16b7d13c6eb5c38364ae006b85bbb7fbb3630321a1cfe0b9fe2530887ee`.
- Incremental input concatenates that original and its seeded edited version:
  one local edit region (1%) per 16 KiB block, no injected duplicate blocks.
  These edits preserve suffix positions; this workload does not test CDC resynchronization
  after real insertions/deletions. That generator change is tracked in [PR #43](https://github.com/rust-codelib/chunkfs/pull/43).
- Identical requested min/avg/max for every comparator: avg in 4/8/16/64 KiB,
  min=avg/4, max=avg*8. QuickCDC sweeps skip in {0, min/2, min} and mask adjustment in {0, 1, 2}.
- Gear is a benchmark-only scalar reference with a fixed table generated with seed 0;
  it does not replace the separate production Gear task. The supplied
  cdc-chunkers Rabin uses a fixed cut mask internally despite its avg parameter.

## Results

The full [CSV](quickcdc.csv) has 208 rows. At min/avg/max=2/8/64 KiB,
QuickCDC below uses skip=min, normalization=1, and enabled duplicate jumps.
Throughput is MiB/s; these are observations on this workload and CPU allocation.

| Dataset | FastCDC | Rabin | Gear ref | QuickCDC | No jumps | Skipped % |
|---|---:|---:|---:|---:|---:|---:|
| random | 2901.6 | 701.1 | 1133.1 | 428.1 | 286.8 | 29.6 |
| repetitive | 2351.2 | 620.5 | 1118.2 | 304.3 | 288.4 | 3.3 |
| incremental | 2733.1 | 679.8 | 1170.8 | 666.0 | 295.9 | 55.8 |
| real | 2611.6 | 618.1 | 1072.1 | 370.9 | 315.1 | 19.1 |

The selected QuickCDC configuration is 1.05–2.25x faster than its no-jump control
in this run. FastCDC, Rabin and Gear ref are faster than QuickCDC on all four
workloads; the gap to Rabin on incremental is about 2%.
On random input the selected configuration and its no-jump control both give
deduplication ratio 1.202. Changing normalization from 0 to 2 changes that ratio
from 1.236 to 1.181 and mean chunk size from 8,905 to 9,259 bytes. Deduplication is
computed with byte-equality checks, not feature-vector matches. Skipped fraction
counts bytes not fed to the rolling fingerprint; feature probes still read bytes.

## Reproduction

Download the linked PDF and run with a new CSV output path:

```sh
taskset --cpu-list 0,1 env CARGO_BUILD_JOBS=1 cargo run --release --example quickcdc-compare --all-features -- /tmp/quickcdc-rerun.csv 4194304 42 3 /path/to/quickcdc-2021.pdf
taskset --cpu-list 0,1 env CARGO_BUILD_JOBS=1 cargo bench --bench quickcdc --all-features
```

Library configuration supports serde; construction validates all size, mask, jump
and index limits. CLI: `--chunker quick`, `--quick-jump` (KiB),
`--quick-normalization`, `--quick-no-duplicate-jumps`. Disable both kinds of jumps
with `--quick-jump 0 --quick-no-duplicate-jumps`; normalization=0 also disables
mask adjustment for the plain BSW control.
