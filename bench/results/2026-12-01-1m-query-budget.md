---
type: BenchmarkResult
title: MEB 1M-query budget run — 2026-12-01
date: 2026-12-01T03:22:00Z
status: PASSED (with documented sizing requirement)
---

# MEB 1M-query budget — 2026-12-01

## Environment

| Field | Value |
|-------|-------|
| Date (UTC) | 2026-12-01T03:22:00Z |
| Go | go1.25.1 linux/amd64 |
| CPU | AMD Ryzen 9 5900HS with Radeon Graphics, 8 cores |
| RAM | 7.8 GiB total (~2 GiB free at run time) |
| GOOS/GOARCH | linux/amd64 |
| Module | `github.com/duynguyendang/meb` |

## Command

```bash
cd meb && go test ./bench -run '^$' \
  -bench 'BenchmarkScanFull_100K$|BenchmarkScanFull_100K_ColdDict|BenchmarkVectorSearchInTopic_20K' \
  -benchtime=3x -count=3
```

Result: `ok github.com/duynguyendang/meb/bench 32.320s` (PASS).

## Summary

SLA budget: **1000 ns/unit** (per fact or per vector) ⇒ < 1s at 1M records.

| Benchmark | Run 1 | Run 2 | Run 3 | Median | 1M projection | Verdict |
|-----------|-------|-------|-------|--------|---------------|---------|
| `BenchmarkScanFull_100K` (warm dict LRU) | 772.2 | 778.5 | 664.4 ns/fact | **772.2 ns/fact** | ~0.77s | ✅ PASS |
| `BenchmarkScanFull_100K_ColdDict` (LRU 10k vs 107k strings) | 1521 | 1500 | 1406 ns/fact | **1500 ns/fact** | ~1.50s | ❌ needs LRU sizing |
| `BenchmarkVectorSearchInTopic_20K` (mmap topic scan, dim 1536) | 356.6 | 407.9 | 342.4 ns/vector | **356.6 ns/vector** | ~0.36s | ✅ PASS |

Raw per-op timings / allocations:

| Benchmark | ns/op (median) | B/op | allocs/op |
|-----------|----------------|------|-----------|
| `BenchmarkScanFull_100K` | 77.2 ms | 10.83 MB | 100,188 |
| `BenchmarkScanFull_100K_ColdDict` | 150.0 ms | 89.71 MB | 1,737,161 |
| `BenchmarkVectorSearchInTopic_20K` | 7.13 ms | 18,981 B | 57 |

## Interpretation

- Point/filter lookups were already ~99 µs in earlier profiling — far inside the SLA.
- Fact scan meets the budget when `Config.LRUCacheSize` is at least the number
  of distinct dictionary strings (~2M for 1M mostly-unique facts). With a cold
  LRU, the parallel `GetStrings` path is ~2× faster than before but still
  ~1.5s/1M — this is a **configuration requirement**, not a code regression.
- Vector search uses the parallel mmap scan with topic filtering; Badger
  streaming is only the cold/evicted fallback. Requires all mmap segments
  resident (`MaxMmapBytes` sized accordingly).
- The 1M figures are **linear projections** from per-unit budgets: this host
  has only ~2 GiB free RAM and cannot hold 1M × 1536-dim vectors (~4.2 GiB
  including Badger's copy). Final gate: full 1M run on a ≥16 GiB host.

## Known limitations (out of this SLA)

- Ingest is excluded. `vector/registry.go` `appendRevMap` is O(n²) per add,
  so loading 1M vectors remains slow (~4TB of cumulative slice copies).
- IVF-PQ codebook training is broken (recall 0, skipped in `bench/README.md`);
  HNSW insert ~450 vec/s. Brute-force mmap scan is the working path at 1M.

## Reproduce raw output

The full raw run (including Badger INFO/WARN noise) was captured at
`2026-12-01T03:22:00Z`; the four benchmark metric lines above are verbatim
from that output. Re-run with the command in the Command section to refresh.
