import type { Pool } from "pg";
import {
  pruneExpiredStreamChunks,
  pruneExpiredWorkflowRuns,
  type StreamRetentionResult,
  type WorkflowRunRetentionResult,
} from "./retention.js";

export type StorageMaintenanceOptions = {
  streamBatchSize: number;
  maxBatches: number;
  runBatchSize: number;
};

type StorageMaintenanceDependencies = {
  pruneStreams: (
    pool: Pool,
    options: { batchSize: number; maxBatches: number },
  ) => Promise<StreamRetentionResult | { deletedRows: number }>;
  pruneRuns: (
    pool: Pool,
    options: { batchSize: number; maxBatches: number },
  ) => Promise<WorkflowRunRetentionResult | { deletedRuns: number }>;
};

const defaultDependencies: StorageMaintenanceDependencies = {
  pruneStreams: pruneExpiredStreamChunks,
  pruneRuns: pruneExpiredWorkflowRuns,
};

/**
 * One task's settled result, with how long it ran. A statement that succeeds
 * but scans far more than it deletes shows up only here.
 */
export type TimedSettledResult<T> = PromiseSettledResult<T> & { durationMs: number };

export type StorageMaintenanceResult = Awaited<ReturnType<typeof runStorageMaintenanceOnce>>;

/** Run every storage task in order while isolating individual failures. */
export async function runStorageMaintenanceOnce(
  pool: Pool,
  options: StorageMaintenanceOptions,
  dependencies: StorageMaintenanceDependencies = defaultDependencies,
) {
  const streams = await settle(() =>
    dependencies.pruneStreams(pool, {
      batchSize: options.streamBatchSize,
      maxBatches: options.maxBatches,
    }),
  );
  const runs = await settle(() =>
    dependencies.pruneRuns(pool, {
      batchSize: options.runBatchSize,
      maxBatches: options.maxBatches,
    }),
  );
  return { streams, runs };
}

export function startStorageMaintenanceLoop(
  pool: Pool,
  options: {
    intervalMs: number;
    maintenance: StorageMaintenanceOptions;
    onResult?: (result: StorageMaintenanceResult) => void;
    onError?: (error: unknown) => void;
  },
  runOnce: (
    pool: Pool,
    options: StorageMaintenanceOptions,
  ) => Promise<unknown> = runStorageMaintenanceOnce,
): { stop(): Promise<void> } {
  if (options.intervalMs === 0) return { stop: async () => {} };

  let stopped = false;
  let active: Promise<void> | null = null;
  const tick = () => {
    if (stopped || active) return;
    active = runOnce(pool, options.maintenance)
      .then((result) => {
        options.onResult?.(result as StorageMaintenanceResult);
      })
      .catch((error: unknown) => options.onError?.(error))
      .finally(() => {
        active = null;
      });
  };

  tick();
  const timer = setInterval(tick, options.intervalMs);
  timer.unref();

  return {
    async stop() {
      stopped = true;
      clearInterval(timer);
      await active;
    },
  };
}

async function settle<T>(operation: () => Promise<T>): Promise<TimedSettledResult<T>> {
  const started = performance.now();
  const elapsed = () => Math.round(performance.now() - started);
  try {
    const value = await operation();
    return { status: "fulfilled", value, durationMs: elapsed() };
  } catch (reason) {
    return { status: "rejected", reason, durationMs: elapsed() };
  }
}
