import { streamsConformance } from "@workflow/world/test-support/streams-conformance.js";
import { Pool } from "pg";
import { afterAll, beforeAll, describe } from "vitest";
import {
  createWorld,
  dropTenantPartitions,
  ensureTenantPartitions,
  runMigrations,
} from "./index.js";

/**
 * The stream contract the runtime's reconnecting reader relies on, checked
 * with upstream's own conformance module (`@workflow/world` 5.5.3 and later):
 * dense chunk numbering shared by `getChunks`, `get` and `getInfo`, a close
 * that adds no chunk and may be repeated, and reads that end once a closed
 * stream is delivered. Two worlds over one database play a writer and a reader
 * in different processes.
 */
const testUrl = process.env.WORKFLOW_WORLD_TEST_URL;
const TENANT = `p_streams_conformance_${String(process.pid)}${Date.now().toString(36)}`;

type World = ReturnType<typeof createWorld>;

let pool: Pool | undefined;
let world: World | undefined;
let secondWorld: World | undefined;

describe.skipIf(!testUrl)("streams", () => {
  beforeAll(async () => {
    pool = new Pool({ connectionString: testUrl, max: 12 });
    await runMigrations(pool);
    await ensureTenantPartitions(pool, TENANT);
    const options = { pool, tenantId: TENANT, deploymentId: "dep_streams" };
    world = createWorld(options);
    secondWorld = createWorld(options);
  }, 60_000);

  afterAll(async () => {
    await world?.close?.();
    await secondWorld?.close?.();
    if (pool) await dropTenantPartitions(pool, TENANT).catch(() => {});
    await pool?.end();
  });

  streamsConformance({
    name: "@evelandhq/workflow-world",
    streams: () => world!.streams,
    secondStreams: () => secondWorld!.streams,
  });
});
