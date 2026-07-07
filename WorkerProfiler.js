// @zakkster/lite-worker-profiler 1.0.0
// Structured-clone cost measurement and SharedArrayBuffer-based cross-thread
// timeline alignment. postMessage serialization cost is invisible to DevTools;
// this library makes it measurable.
//
// Two independent primitives:
//   1. createMessageProfiler -- measure structuredClone cost per payload,
//      wrap postMessage to record every send in a preallocated ring buffer.
//   2. syncClock / workerSyncClock -- NTP-style clock offset measurement
//      via SharedArrayBuffer + Atomics for aligning traces across threads.
//
// Copyright (c) 2026 Zahary Shinikchiev <shinikchiev@yahoo.com>
// MIT License

export const VERSION = '1.0.0';

function pow2(n) { let p = 1; while (p < n) p <<= 1; return p; }

const NOW = typeof performance !== 'undefined' && performance.now
    ? function () { return performance.now(); }
    : function () { return Date.now(); };

// ---------------------------------------------------------------------------
// Payload size estimation
// ---------------------------------------------------------------------------

// Replacer that stubs binary payloads with a tiny placeholder so
// JSON.stringify doesn't explode a nested Float32Array into a huge
// { "0": 0, "1": 0, ... } dictionary. Binary byte-lengths are counted
// separately via walkBinary() below.
function estimateReplacer(_key, value) {
    if (value instanceof ArrayBuffer) return '<buf>';
    if (ArrayBuffer.isView(value)) return '<view>';
    if (typeof Blob !== 'undefined' && value instanceof Blob) return '<blob>';
    return value;
}

// Recursively sum byteLength / size of binary payloads found in a nested
// structure. Uses a WeakSet to survive cycles (structuredClone handles
// them, so an honest estimator should too). Called once per estimateBytes
// call; not on any per-frame hot path.
function walkBinary(v, seen) {
    if (v === null || typeof v !== 'object') return 0;
    if (v instanceof ArrayBuffer) return v.byteLength;
    if (ArrayBuffer.isView(v)) return v.byteLength;
    if (typeof Blob !== 'undefined' && v instanceof Blob) return v.size;
    if (seen.has(v)) return 0;
    seen.add(v);
    var sum = 0;
    if (Array.isArray(v)) {
        for (var i = 0; i < v.length; i++) sum += walkBinary(v[i], seen);
    } else {
        for (var k in v) if (Object.prototype.hasOwnProperty.call(v, k)) sum += walkBinary(v[k], seen);
    }
    return sum;
}

/**
 * Estimate the byte cost of a payload through structuredClone.
 *
 * - `ArrayBuffer` / `TypedArray` / `DataView` / `Blob` at the top level
 *   report their exact byteLength or size.
 * - For plain objects/arrays, walks once to sum any nested binary
 *   payloads (Float32Array embedded in a mesh object etc.), then adds a
 *   JSON-heuristic estimate for the non-binary parts. The heuristic
 *   uses a replacer that stubs binary payloads so `JSON.stringify` does
 *   NOT explode a TypedArray into a `{"0":0,"1":0,...}` dictionary and
 *   grossly overestimate.
 * - Cycles are tolerated via a WeakSet.
 * - Non-serializable input (functions, DOM nodes) falls back to 256 bytes.
 *
 * This is a COLD PATH helper -- don't call per frame.
 *
 * @param {any} data
 * @returns {number} estimated bytes
 */
export function estimateBytes(data) {
    if (data === null || data === undefined) return 0;
    // Fast paths for the common case where the payload IS a buffer.
    if (data instanceof ArrayBuffer) return data.byteLength;
    if (ArrayBuffer.isView(data)) return data.byteLength;
    if (typeof Blob !== 'undefined' && data instanceof Blob) return data.size;

    // Nested case: sum binary and JSON parts separately.
    var binaryBytes = walkBinary(data, new WeakSet());
    try {
        var json = JSON.stringify(data, estimateReplacer);
        return binaryBytes + (json ? json.length * 2 : 0);
    } catch (_e) {
        return binaryBytes || 256;
    }
}

// ---------------------------------------------------------------------------
// createMessageProfiler
// ---------------------------------------------------------------------------

/**
 * @typedef {object} MessageProfiler
 * @property {(data: any) => MeasureResult} measure
 * @property {(target: Worker|MessagePort) => WrappedTarget} wrap
 * @property {() => MeasureResult[]} getMessages
 * @property {number} count
 * @property {() => ProfileSummary} summary
 * @property {() => void} reset
 */

/**
 * Create a message profiler with a preallocated ring buffer.
 *
 * @param {object} [options]
 * @param {number} [options.capacity=256]   Ring buffer size.
 * @param {boolean} [options.estimateSize=true]  Estimate payload bytes.
 * @param {(r: MeasureResult) => void} [options.onMessage]
 *   Called after each measured postMessage.
 * @returns {MessageProfiler}
 */
export function createMessageProfiler(options) {
    var opts = options || {};
    var cap = pow2(opts.capacity || 256);
    var mask = cap - 1;
    var doEstimate = opts.estimateSize !== false;
    var onMessage = opts.onMessage || null;

    // SoA ring buffer
    var rTimestamp = new Float64Array(cap);
    var rCloneMs = new Float64Array(cap);
    var rPostMs = new Float64Array(cap);
    var rBytes = new Float64Array(cap);
    var head = 0;
    var count = 0;

    // Reusable result object for onMessage (zero alloc per callback)
    var reusable = { cloneMs: 0, postMs: 0, bytes: 0, timestamp: 0 };

    /**
     * Measure the structuredClone cost of a payload without sending it.
     * Returns { cloneMs, bytes }. Non-cloneable payloads (functions, DOM
     * nodes, etc.) return `cloneMs: 0` -- matches `wrap()`'s silent-catch
     * behavior, since a diagnostic tool that throws during profiling would
     * mask the actual bug the user is investigating.
     *
     * @param {any} data
     * @returns {{ cloneMs: number, bytes: number }}
     */
    function measure(data) {
        var bytes = doEstimate ? estimateBytes(data) : 0;
        var t0 = NOW();
        try { structuredClone(data); } catch (_e) { return { cloneMs: 0, bytes: bytes }; }
        var t1 = NOW();
        return { cloneMs: t1 - t0, bytes: bytes };
    }

    /**
     * Record a measurement into the ring buffer.
     * @internal
     */
    function record(cloneMs, postMs, bytes) {
        var slot = head & mask;
        rTimestamp[slot] = NOW();
        rCloneMs[slot] = cloneMs;
        rPostMs[slot] = postMs;
        rBytes[slot] = bytes;
        head++;
        if (count < cap) count++;

        if (onMessage !== null) {
            reusable.cloneMs = cloneMs;
            reusable.postMs = postMs;
            reusable.bytes = bytes;
            reusable.timestamp = rTimestamp[slot];
            onMessage(reusable);
        }
    }

    /**
     * Wrap a Worker or MessagePort so every postMessage is measured.
     *
     * Overhead: `wrap()` clones the payload TWICE per send -- once via
     * `structuredClone()` to isolate the clone cost as `cloneMs`, and
     * once again inside the real `postMessage()` call (which is what
     * `postMs` measures). Wrapped `postMessage` is therefore about 2x
     * slower than unwrapped when the payload is large. For steady-state
     * profiling of a hot messaging path, prefer calling `measure()` on
     * a representative payload once, or sample selectively.
     *
     * @param {Worker|MessagePort} target
     * @returns {Worker|MessagePort} same target, with postMessage wrapped
     */
    function wrap(target) {
        var original = target.postMessage.bind(target);
        target.postMessage = function (data, transferOrOpts) {
            var bytes = doEstimate ? estimateBytes(data) : 0;

            // Measure clone cost via structuredClone (the same algorithm
            // postMessage uses internally).
            var tc0 = NOW();
            try { structuredClone(data); } catch (_e) { /* non-cloneable: cost = 0 */ }
            var tc1 = NOW();
            var cloneMs = tc1 - tc0;

            // Measure postMessage wall time (includes internal clone + posting)
            var tp0 = NOW();
            if (transferOrOpts !== undefined) {
                original(data, transferOrOpts);
            } else {
                original(data);
            }
            var tp1 = NOW();
            var postMs = tp1 - tp0;

            record(cloneMs, postMs, bytes);
        };
        return target;
    }

    /**
     * Get all recorded messages from the ring buffer.
     * @returns {Array<{cloneMs: number, postMs: number, bytes: number, timestamp: number}>}
     */
    function getMessages() {
        var result = [];
        var n = Math.min(count, cap);
        for (var k = 0; k < n; k++) {
            var slot = (head - n + k + cap) & mask;
            result.push({
                cloneMs: rCloneMs[slot],
                postMs: rPostMs[slot],
                bytes: rBytes[slot],
                timestamp: rTimestamp[slot]
            });
        }
        return result;
    }

    /**
     * Aggregate statistics.
     */
    function summary() {
        var n = Math.min(count, cap);
        if (n === 0) return { count: 0, totalCloneMs: 0, totalPostMs: 0, totalBytes: 0, avgCloneMs: 0, avgPostMs: 0, maxCloneMs: 0, maxPostMs: 0 };
        var tc = 0, tp = 0, tb = 0, mc = 0, mp = 0;
        for (var k = 0; k < n; k++) {
            var slot = (head - n + k + cap) & mask;
            tc += rCloneMs[slot]; tp += rPostMs[slot]; tb += rBytes[slot];
            if (rCloneMs[slot] > mc) mc = rCloneMs[slot];
            if (rPostMs[slot] > mp) mp = rPostMs[slot];
        }
        return {
            count: n, totalCloneMs: tc, totalPostMs: tp, totalBytes: tb,
            avgCloneMs: tc / n, avgPostMs: tp / n, maxCloneMs: mc, maxPostMs: mp
        };
    }

    function reset() { head = 0; count = 0; }

    return {
        measure: measure,
        wrap: wrap,
        getMessages: getMessages,
        summary: summary,
        reset: reset,
        get count() { return Math.min(count, cap); }
    };
}

// ---------------------------------------------------------------------------
// SAB clock sync -- NTP-style offset measurement
// ---------------------------------------------------------------------------

// SharedArrayBuffer layout (40 bytes total):
//   Int32Array  [0]    = sync flag (0=idle, 1=main_ready, 2=worker_done)
//   Int32Array  [1]    = round count
//   Float64Array [1]   = main_t  (bytes 8-15)
//   Float64Array [2]   = worker_t (bytes 16-23)
//   Float64Array [3]   = best offset (bytes 24-31)
//   Float64Array [4]   = round-trip (bytes 32-39)

var SAB_BYTES = 40;
var FLAG_IDLE = 0;
var FLAG_MAIN_READY = 1;
var FLAG_WORKER_DONE = 2;

/**
 * Allocate a SharedArrayBuffer for clock sync.
 * @returns {SharedArrayBuffer}
 */
export function createSyncBuffer() {
    return new SharedArrayBuffer(SAB_BYTES);
}

/**
 * Main-thread side of the clock sync protocol.
 * Performs `rounds` NTP-style exchanges and returns the median offset.
 * The offset means: workerTime = mainTime - offset.
 *
 * @param {SharedArrayBuffer} sab   Created by createSyncBuffer.
 * @param {object} [options]
 * @param {number} [options.rounds=5]   Number of exchange rounds.
 * @param {number} [options.timeoutMs=2000]  Timeout per round.
 * @returns {Promise<{offsetMs: number, rttMs: number, rounds: number}>}
 */
export async function syncClock(sab, options) {
    var opts = options || {};
    var rounds = opts.rounds || 5;
    var timeout = opts.timeoutMs || 2000;

    var flags = new Int32Array(sab, 0, 2);
    var times = new Float64Array(sab, 8);

    var offsets = [];
    var rtts = [];

    for (var r = 0; r < rounds; r++) {
        // Write main timestamp and signal
        var mainT0 = NOW();
        times[0] = mainT0;              // main_t
        flags[1] = r;
        Atomics.store(flags, 0, FLAG_MAIN_READY);
        Atomics.notify(flags, 0);

        // Wait for worker to respond
        var deadline = NOW() + timeout;
        while (Atomics.load(flags, 0) !== FLAG_WORKER_DONE) {
            await sleep1();
            if (NOW() > deadline) break;
        }

        if (Atomics.load(flags, 0) !== FLAG_WORKER_DONE) continue;

        var mainT1 = NOW();
        var workerT = times[1];          // worker_t

        // NTP offset: (mainT0 + mainT1) / 2 - workerT
        // This assumes symmetric latency.
        var rtt = mainT1 - mainT0;
        var offset = (mainT0 + mainT1) / 2 - workerT;
        offsets.push(offset);
        rtts.push(rtt);

        // Reset for next round. Notify so the worker's Atomics.wait on
        // WORKER_DONE wakes up promptly instead of stalling to timeout.
        Atomics.store(flags, 0, FLAG_IDLE);
        Atomics.notify(flags, 0);
    }

    if (offsets.length === 0) {
        return { offsetMs: 0, rttMs: 0, rounds: 0 };
    }

    // Round selection. NTP-style: sort *rounds* (not offsets and rtts
    // independently -- that would return an offset and RTT from
    // *different* rounds). Take the round with the median RTT: it
    // preserves robustness against a single stalled round while
    // reporting offset+rtt from the same sample.
    //
    // Under heavy main-thread saturation the wake-latency assumption in
    // the NTP formula (`offset = midT - workerT` assumes symmetric
    // one-way latency) is violated -- waking the main thread while it's
    // busy rendering or handling DOM events takes longer than waking
    // an idle worker, so `mainT1` is delayed and the offset skews.
    // The median RTT sample tends to have the least jitter and thus
    // the smallest asymmetry, but running syncClock() during a
    // quiescent moment (post-load, before heavy work) is the reliable
    // way to get a clean reading.
    var samples = new Array(offsets.length);
    for (var s = 0; s < offsets.length; s++) samples[s] = { offset: offsets[s], rtt: rtts[s] };
    samples.sort(function (a, b) { return a.rtt - b.rtt; });
    var midIdx = Math.floor(samples.length / 2);

    var result = {
        offsetMs: samples[midIdx].offset,
        rttMs: samples[midIdx].rtt,
        rounds: samples.length
    };

    // Write the offset to the SAB for the worker to read
    times[2] = result.offsetMs;

    return result;
}

/**
 * Worker-thread side of the clock sync protocol.
 * Call this inside the worker when it receives the SAB.
 * Blocks on Atomics.wait (safe in workers, not on main thread).
 *
 * @param {SharedArrayBuffer} sab
 * @param {object} [options]
 * @param {number} [options.rounds=5]
 * @param {number} [options.timeoutMs=2000]
 */
export function workerSyncClock(sab, options) {
    var opts = options || {};
    var rounds = opts.rounds || 5;
    var timeout = opts.timeoutMs || 2000;

    var flags = new Int32Array(sab, 0, 2);
    var times = new Float64Array(sab, 8);

    for (var r = 0; r < rounds; r++) {
        // Wait for main to signal MAIN_READY. If flag is already !== IDLE
        // (main got here first), Atomics.wait returns 'not-equal' immediately.
        var result = Atomics.wait(flags, 0, FLAG_IDLE, timeout);
        if (result === 'timed-out') continue;

        if (Atomics.load(flags, 0) !== FLAG_MAIN_READY) continue;

        // Record worker timestamp
        var workerT = NOW();
        times[1] = workerT;

        // Signal done
        Atomics.store(flags, 0, FLAG_WORKER_DONE);
        Atomics.notify(flags, 0);

        // Wait for main to acknowledge (reset to IDLE, or begin the next
        // round). Using Atomics.wait here is essential: a busy-wait spin
        // loop can miss a fast IDLE -> MAIN_READY transition on main's
        // side (main can flip through IDLE in microseconds when scheduled
        // back-to-back) and stall for the full timeout every round.
        // Atomics.wait sleeps while flag == WORKER_DONE and wakes on any
        // store+notify, so it can't miss a transition.
        Atomics.wait(flags, 0, FLAG_WORKER_DONE, timeout);
    }
}

/**
 * Read the computed clock offset from the SAB (after sync completes).
 * @param {SharedArrayBuffer} sab
 * @returns {number} offsetMs (workerTime = mainTime - offset)
 */
export function readOffset(sab) {
    var times = new Float64Array(sab, 8);
    return times[2];
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function sleep1() { return new Promise(function (r) { setTimeout(r, 1); }); }
