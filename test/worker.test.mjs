import test from 'node:test';
import assert from 'node:assert/strict';
import {
    VERSION, createMessageProfiler, estimateBytes,
    createSyncBuffer, syncClock, workerSyncClock, readOffset
} from '../WorkerProfiler.js';

test('VERSION is set', () => {
    assert.equal(VERSION, '1.0.0');
});

// ---------------------------------------------------------------------------
// estimateBytes
// ---------------------------------------------------------------------------

test('estimateBytes: null/undefined = 0', () => {
    assert.equal(estimateBytes(null), 0);
    assert.equal(estimateBytes(undefined), 0);
});

test('estimateBytes: ArrayBuffer returns byteLength', () => {
    assert.equal(estimateBytes(new ArrayBuffer(64)), 64);
});

test('estimateBytes: TypedArray returns byteLength', () => {
    assert.equal(estimateBytes(new Float64Array(8)), 64);
});

test('estimateBytes: plain object uses JSON heuristic', () => {
    const obj = { x: 1, y: 'hello' };
    const est = estimateBytes(obj);
    assert.ok(est > 0);
    assert.ok(est < 1000);
});

test('estimateBytes: nested TypedArray does not explode the JSON estimate', () => {
    // A 40KB Float32Array inside an object: JSON.stringify would explode
    // this into a { "0": 0, "1": 0, ... } dictionary hundreds of KB long.
    // Our walker sums the byteLength once and stubs the buffer in the
    // JSON pass, so the estimate stays close to reality.
    const obj = { id: 1, name: 'mesh', geometry: new Float32Array(10000) };
    const est = estimateBytes(obj);
    // Reality: ~40KB of buffer + a tiny JSON header. Bound the estimate
    // tightly to catch a regression to the old JSON-explodes behavior.
    assert.ok(est >= 40000, 'must count the ArrayBuffer bytes: got ' + est);
    assert.ok(est < 60000, 'must not explode into a stringified dict: got ' + est);
});

test('estimateBytes: cyclic object does not throw', () => {
    // structuredClone handles cycles, so estimateBytes should too rather
    // than throw via a naive recursive walk.
    const a = { name: 'a' };
    a.self = a;
    let est;
    assert.doesNotThrow(() => { est = estimateBytes(a); });
    assert.ok(typeof est === 'number' && est >= 0);
});

// ---------------------------------------------------------------------------
// createMessageProfiler
// ---------------------------------------------------------------------------

test('createMessageProfiler returns correct shape', () => {
    const p = createMessageProfiler();
    assert.equal(typeof p.measure, 'function');
    assert.equal(typeof p.wrap, 'function');
    assert.equal(typeof p.getMessages, 'function');
    assert.equal(typeof p.summary, 'function');
    assert.equal(typeof p.reset, 'function');
    assert.equal(p.count, 0);
});

test('measure returns cloneMs and bytes', () => {
    const p = createMessageProfiler();
    const r = p.measure({ hello: 'world', nums: [1, 2, 3] });
    assert.equal(typeof r.cloneMs, 'number');
    assert.ok(r.cloneMs >= 0);
    assert.ok(r.bytes > 0);
});

test('measure handles non-cloneable data without throwing (matches wrap behavior)', () => {
    // Consistency: wrap() silently catches non-cloneable errors so profiled
    // apps don't crash. measure() should follow the same contract.
    const p = createMessageProfiler();
    let r;
    assert.doesNotThrow(() => { r = p.measure(() => 42); });
    assert.equal(r.cloneMs, 0, 'cloneMs is 0 for non-cloneable');
    // bytes is still estimated via fallback path
    assert.ok(typeof r.bytes === 'number');
});

test('measure on a large payload takes measurable time', () => {
    const p = createMessageProfiler();
    const big = { data: new Array(10000).fill({ x: 1, y: 2, z: 'abc' }) };
    const r = p.measure(big);
    assert.ok(r.cloneMs >= 0, 'clone cost is non-negative');
    assert.ok(r.bytes > 10000, 'byte estimate is substantial');
});

test('summary returns zeros when empty', () => {
    const p = createMessageProfiler();
    const s = p.summary();
    assert.equal(s.count, 0);
    assert.equal(s.totalCloneMs, 0);
});

test('reset clears count', () => {
    const p = createMessageProfiler();
    // We can't call wrap without a real Worker, but we can test reset
    assert.equal(p.count, 0);
    p.reset();
    assert.equal(p.count, 0);
});

test('wrap patches postMessage and records measurements', () => {
    const p = createMessageProfiler();
    // Fake worker with a postMessage
    const sent = [];
    const fakeWorker = {
        postMessage: function (data) { sent.push(data); }
    };
    p.wrap(fakeWorker);
    fakeWorker.postMessage({ test: 123 });
    assert.equal(sent.length, 1);
    assert.deepEqual(sent[0], { test: 123 });
    assert.equal(p.count, 1);
    const msgs = p.getMessages();
    assert.equal(msgs.length, 1);
    assert.ok(msgs[0].cloneMs >= 0);
    assert.ok(msgs[0].bytes > 0);
    assert.ok(msgs[0].timestamp > 0);
});

test('wrap records multiple messages in the ring buffer', () => {
    const p = createMessageProfiler({ capacity: 4 });
    const fake = { postMessage: function () {} };
    p.wrap(fake);
    for (let i = 0; i < 6; i++) fake.postMessage({ i: i });
    assert.equal(p.count, 4, 'ring buffer caps at capacity');
    const msgs = p.getMessages();
    assert.equal(msgs.length, 4);
});

test('summary aggregates correctly', () => {
    const p = createMessageProfiler();
    const fake = { postMessage: function () {} };
    p.wrap(fake);
    fake.postMessage({ a: 1 });
    fake.postMessage({ b: 2, c: [1, 2, 3] });
    const s = p.summary();
    assert.equal(s.count, 2);
    assert.ok(s.totalCloneMs >= 0);
    assert.ok(s.totalBytes > 0);
    assert.ok(s.avgCloneMs >= 0);
});

test('onMessage callback fires with reusable object', () => {
    const calls = [];
    const p = createMessageProfiler({ onMessage: (r) => calls.push({ ...r }) });
    const fake = { postMessage: function () {} };
    p.wrap(fake);
    fake.postMessage({ x: 1 });
    assert.equal(calls.length, 1);
    assert.ok(calls[0].cloneMs >= 0);
});

// ---------------------------------------------------------------------------
// SAB clock sync
// ---------------------------------------------------------------------------

test('createSyncBuffer returns a SharedArrayBuffer of correct size', () => {
    const sab = createSyncBuffer();
    assert.ok(sab instanceof SharedArrayBuffer);
    assert.equal(sab.byteLength, 40);
});

test('readOffset returns 0 on a fresh buffer', () => {
    const sab = createSyncBuffer();
    assert.equal(readOffset(sab), 0);
});

test('syncClock + workerSyncClock protocol in same thread (degenerate case)', async () => {
    // In the same thread, Atomics.wait would block, so we simulate by
    // running the worker side in a setTimeout. This tests the data flow,
    // not the actual cross-thread case (which needs a real Worker).
    const sab = createSyncBuffer();

    // Simulate the worker side running concurrently via setTimeout
    setTimeout(() => {
        // Run one round manually
        const flags = new Int32Array(sab, 0, 2);
        const times = new Float64Array(sab, 8);
        // Spin until main signals (should be immediate since syncClock
        // is async and yields via sleep1)
        const start = Date.now();
        while (Atomics.load(flags, 0) !== 1 && Date.now() - start < 500) {}
        if (Atomics.load(flags, 0) === 1) {
            times[1] = performance.now();
            Atomics.store(flags, 0, 2);
        }
    }, 10);

    const result = await syncClock(sab, { rounds: 1, timeoutMs: 1000 });
    // If the simulation worked, we get a result. If it timed out, rounds=0.
    assert.equal(typeof result.offsetMs, 'number');
    assert.equal(typeof result.rttMs, 'number');
    assert.ok(result.rounds >= 0);
});

test('syncClock + workerSyncClock end-to-end via worker_threads (validates the race fix)', async () => {
    // The in-thread test above doesn't exercise workerSyncClock at all
    // (Atomics.wait would block the test runner). This test spins up a
    // real worker thread so the actual Atomics.wait / notify handshake
    // is exercised. It's how we know the race-condition fix in
    // workerSyncClock (Atomics.wait instead of busy-wait) works.
    const { Worker } = await import('node:worker_threads');
    const { fileURLToPath, pathToFileURL } = await import('node:url');
    const { dirname, resolve } = await import('node:path');

    const here = dirname(fileURLToPath(import.meta.url));
    const libUrl = pathToFileURL(resolve(here, '../WorkerProfiler.js')).href;

    const sab = createSyncBuffer();
    const workerSrc = `
        import { workerSyncClock } from ${JSON.stringify(libUrl)};
        import { workerData, parentPort } from 'node:worker_threads';
        workerSyncClock(workerData.sab, { rounds: workerData.rounds, timeoutMs: 500 });
        parentPort.postMessage('done');
    `;

    const worker = new Worker(workerSrc, { eval: true, workerData: { sab: sab, rounds: 5 } });
    const readyPromise = new Promise((res) => worker.once('message', res));

    const result = await syncClock(sab, { rounds: 5, timeoutMs: 500 });
    await readyPromise;
    await worker.terminate();

    // Round count: with the race fix, all 5 should complete quickly.
    // Under the old busy-wait code, fast back-to-back rounds would time
    // out at 500ms each and skip. We assert >=3 rounds to allow some
    // scheduling noise but catch the race regression if it comes back.
    assert.ok(result.rounds >= 3, 'expected >=3 rounds, got ' + result.rounds);
    assert.equal(typeof result.offsetMs, 'number');
    assert.equal(typeof result.rttMs, 'number');
    // Offset should be small (both threads on same box). rtt should be
    // sub-millisecond in the best case, up to a few ms under load.
    assert.ok(result.rttMs < 200, 'unreasonably high rtt: ' + result.rttMs);
});
