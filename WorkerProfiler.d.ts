export declare const VERSION: string;

export interface MeasureResult {
    cloneMs: number;
    bytes: number;
}

export interface MessageEntry {
    cloneMs: number;
    postMs: number;
    bytes: number;
    timestamp: number;
}

export interface ProfileSummary {
    count: number;
    totalCloneMs: number;
    totalPostMs: number;
    totalBytes: number;
    avgCloneMs: number;
    avgPostMs: number;
    maxCloneMs: number;
    maxPostMs: number;
}

export interface MessageProfilerOptions {
    capacity?: number;
    estimateSize?: boolean;
    onMessage?: (r: MessageEntry) => void;
}

export interface MessageProfiler {
    measure(data: any): MeasureResult;
    wrap<T extends { postMessage: Function }>(target: T): T;
    getMessages(): MessageEntry[];
    summary(): ProfileSummary;
    reset(): void;
    readonly count: number;
}

export interface SyncResult {
    offsetMs: number;
    rttMs: number;
    rounds: number;
}

export interface SyncOptions {
    rounds?: number;
    timeoutMs?: number;
}

export function estimateBytes(data: any): number;
export function createMessageProfiler(options?: MessageProfilerOptions): MessageProfiler;
export function createSyncBuffer(): SharedArrayBuffer;
export function syncClock(sab: SharedArrayBuffer, options?: SyncOptions): Promise<SyncResult>;
export function workerSyncClock(sab: SharedArrayBuffer, options?: SyncOptions): void;
export function readOffset(sab: SharedArrayBuffer): number;
