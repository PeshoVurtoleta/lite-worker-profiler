# Changelog

## [1.0.0] - 2026-07-07

Initial release. Structured-clone cost measurement + SAB clock sync.

### Added

- `createMessageProfiler(options?)` -- preallocated ring buffer for
  measuring `structuredClone` cost per payload. `wrap(worker)` patches
  `postMessage` to record every send automatically. Note that `wrap()`
  clones the payload twice per send (once for `cloneMs`, once inside
  the real `postMessage` for `postMs`) so wrapped `postMessage` is
  ~2x slower than unwrapped; use `measure()` for a one-shot clone
  cost without the double-clone tax.
- Both `measure()` and `wrap()` silently catch structured-clone
  failures (functions, DOM nodes) and report `cloneMs: 0` -- a
  diagnostic tool that throws during profiling would mask the actual
  bug being investigated.
- `estimateBytes(data)` -- heuristic payload size estimation. Walks
  nested objects to sum binary payload byte-lengths separately from
  the JSON heuristic, so a nested `Float32Array` inside an object is
  counted as its `byteLength` rather than blown up into a stringified
  `{"0":0,"1":0,...}` dictionary. Tolerates cycles via `WeakSet`.
- `createSyncBuffer()` / `syncClock(sab)` / `workerSyncClock(sab)` --
  NTP-style clock offset measurement via SharedArrayBuffer + Atomics
  for aligning traces across threads. Worker side uses `Atomics.wait`
  on both halves of the handshake (not a busy-wait spin) so fast
  back-to-back rounds can't miss the IDLE transition and stall for
  the full round timeout; main side notifies after every state store.
  `syncClock` returns the median-RTT round; `offsetMs` and `rttMs`
  come from the SAME sample (previously they were sorted
  independently and could belong to different rounds). Wake-latency
  asymmetry means the reading skews under heavy main-thread load --
  call during quiescent periods for the cleanest offset.
- `readOffset(sab)` -- read the computed offset from the SAB.
- Full `WorkerProfiler.d.ts`. 21 tests under `node --test`, including
  a real `node:worker_threads` end-to-end validating the SAB protocol.
- Interactive demo (`demo/index.html`) with inline Blob-URL worker
  showing live clone-cost profiling and clock-sync visualisation.
