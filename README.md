# dsh-lubric

[中文](./README.zh.md)

> Acceleration layer for DeepSeek Harness session loading. The on-disk format is unchanged.

DeepSeek Harness stores each session as a JSONL log compressed into a sequence of
independent zstd frames, appending one frame per write batch. A session that has been
used for months may contain hundreds of thousands of frames and hundreds of megabytes
of decompressed text.

Loading such a session requires decompressing and parsing the entire log, even when the
caller only needs the most recent turns. `dsh-lubric` removes that cost through lazy
materialisation, frame coalescing and a persistent frame index, while leaving the
storage format byte-for-byte compatible with the unmodified reader.

## Results

Measured on a session containing 308,787 events (769 MB decompressed, 106 MB compressed).
The workload is "open the session and return the last 50 messages", which is what the
Web GUI performs when a session is opened.

| Scenario | Baseline | dsh-lubric |
|---|---|---|
| Open and read the final 50 messages, warm index | 4,684 ms | **15 ms** |
| Open and read the final 50 messages, cold index | 4,684 ms | 110 ms |
| Read the final 2,000 lines | — | 5.6 ms |
| Heap after opening the session | 1,459 MB | **13 MB** |

Decompression throughput reaches approximately 5.4 GB/s, which exceeds the sequential
read throughput of the reference NVMe device (4.7 GB/s).

## How it works

### 1. Lazy materialisation

`sessionQuery.observeSession()` calls `handle.read(0, undefined)`, which materialises the
whole log, while the pagination layer downstream only returns a window near the tail.
`read()` therefore returns an array proxy whose length is known immediately and whose
elements are parsed on first access. Only the window that the caller actually inspects
is ever decoded.

### 2. Frame coalescing

The reader only depends on two structural guarantees: frames are scanned individually,
and the first frame contains exactly one header line. The frame boundaries themselves
carry no meaning, so writes may be regrouped into larger frames without changing the
format. Coalescing happens at three moments: after a write handle closes, on demand when
a fragmented session is opened, and as a delayed background pass at startup for sessions
left fragmented by an unclean shutdown.

Every rewrite is staged into a temporary file, verified line by line against the source,
and only then atomically renamed. A failed verification leaves the original in place.

### 3. Persistent frame index

Scanning the frame structure yields the byte range of every frame; decompressing once
yields the first line number of every frame. Both are stored in a cache file outside the
session directory and validated against the size and modification time of the source.
A valid index allows a session to be opened without reading the log at all: frame payloads
are fetched with seek operations when they are needed.

### 4. Native backend

A napi-rs module performs reading, frame scanning, decompression, line indexing and buffer
delivery. Frames are decompressed in parallel across threads, and the index is computed
once and cached. The module is required: the repository ships the prebuilt binary
(`native/lubric-native/lubric_native.node`), and the plugin throws when it cannot be
loaded.

JSON parsing is deliberately **not** replaced. Measurements show that constructing
hundreds of thousands of JavaScript objects from native code is roughly eight times
slower than `JSON.parse`, so the takeover boundary is placed immediately before the data
becomes a JavaScript value.

## Install

```bash
dsh plugin --profile web add github:Cong0707/dsh-lubric
# restart dsh
```

The repository ships the prebuilt native module, so installation involves no build step.

Installation from a local checkout is equally supported:

```bash
dsh plugin --profile web add file:/path/to/dsh-lubric
```

The package is a standard plugin bundle. Its `cordis.patch.yml` inserts this plugin in
takeover mode; once the stock persistence service is registered, the plugin installs its
own implementation on the same service instance. The DSH loader applies the patch
automatically. Uninstalling with `dsh plugin remove` removes the patch as well.

No command-line tool, profile copy or environment variable is introduced.

## Design principles

1. **One representation on disk.** Sessions remain valid JSONL+zstd frame sequences.
   No sidecar files, no renamed artifacts, no additional fields.
2. **The index is a cache.** A missing, stale or corrupted index falls back to scanning.
3. **Failure degrades, never corrupts.** A missing or incompatible native module makes the
   plugin fail at startup instead of falling back to a slower path; an unverifiable
   rewrite is discarded.
4. **No internal package imports.** The plugin obtains the persistence base class from the
   running instance instead of importing it, so it does not depend on the caller's
   dependency tree.

## Limitations

- Sessions stored as highly fragmented frames cannot use the lazy path until they have
  been coalesced; the first open of such a session is limited to the full-read speedup.
- The Web frontend requires no modification. It already paginates, so the observed cost
  originates entirely in the backend read path.
- Replacing JSON parsing is counterproductive and is not attempted.

## Documentation

- [Design](./docs/design.md) — architecture, boundaries and rejected approaches
- [Performance](./docs/performance.md) — measurement method and full results
- [Internals](./docs/internals.md) — frame model, index format, native backend
- [Limitations](./docs/limitations.md) — known constraints and failure modes

## Licence

MIT