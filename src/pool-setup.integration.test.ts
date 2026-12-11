import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";
import { createWorld, ensureTenantPartitions, runMigrations } from "./index.js";
import { dropTenantPartitions } from "./migrate.js";
import { prepareWorldPool } from "./pool-setup.js";

/**
 * The World's timestamp columns are `timestamp without time zone`, written by
 * `now()` defaults and read back as UTC. A server, database or role whose
 * TimeZone is not UTC makes `now()` write local wall time, so every
 * `createdAt` came back shifted by the offset -- and the runtime derives
 * workflow time from event timestamps, so every durable sleep resumed that
 * much late (east of UTC) or early (west of it).
 *
 * The URL here forces a non-UTC session the way such a server would.
 *
 * Set `WORKFLOW_WORLD_TEST_URL` to a scratch database to run it.
 */
const testUrl = process.env.WORKFLOW_WORLD_TEST_URL;
const suffix = `${String(process.pid)}${Date.now().toString(36)}`;
const TENANT = `p_utc_${suffix}`;
const SHANGHAI = "Asia/Shanghai";

function withSessionTimeZone(url: string, timeZone: string): string {
  const parsed = new URL(url);
  parsed.searchParams.set("options", `-c TimeZone=${timeZone}`);
  return parsed.toString();
}

describe.skipIf(!testUrl)("a World on a server whose time zone is not UTC", () => {
  const shanghaiUrl = testUrl ? withSessionTimeZone(testUrl, SHANGHAI) : "";
  let admin: Pool;
  const worlds: Array<ReturnType<typeof createWorld>> = [];
  const pools: Pool[] = [];

  beforeAll(async () => {
    admin = new Pool({ connectionString: testUrl, max: 2 });
    await runMigrations(admin);
    await ensureTenantPartitions(admin, TENANT);
  }, 60_000);

  afterAll(async () => {
    await Promise.all(worlds.map(async (world) => await world.close?.()));
    await Promise.all(pools.map(async (pool) => await pool.end().catch(() => {})));
    await admin
      .query("delete from workflow.workflow_runs where tenant_id = $1", [TENANT])
      .catch(() => {});
    await dropTenantPartitions(admin, TENANT).catch(() => {});
    await admin?.end().catch(() => {});
  });

  test("the test URL really opens non-UTC sessions", async () => {
    const probe = new Pool({ connectionString: shanghaiUrl, max: 1 });
    pools.push(probe);
    const { rows } = await probe.query<{ TimeZone: string }>("show timezone");
    expect(rows[0]?.TimeZone).toBe(SHANGHAI);
  });

  async function expectTimestampsHold(world: ReturnType<typeof createWorld>): Promise<void> {
    const before = Date.now();
    const created = await world.events.create(null, {
      eventType: "run_created",
      eventData: { deploymentId: "dep_utc", workflowName: "utc", input: [] },
      specVersion: 9,
    });
    const runId = created.run!.runId;
    const resumeAt = new Date(Date.now() + 5 * 60_000);
    await world.events.create(runId, {
      eventType: "wait_created",
      correlationId: `wait_${runId}`,
      eventData: { resumeAt },
    } as Parameters<typeof world.events.create>[1]);
    const after = Date.now();

    const run = await world.runs.get(runId);
    const { data: events } = await world.events.list({ runId, pagination: { limit: 10 } });
    const wait = events.find((event) => event.eventType === "wait_created");
    // The stored value as UTC epoch milliseconds: `extract(epoch ...)` of a
    // `timestamp without time zone` ignores the session's time zone.
    const { rows } = await admin.query<{ resume_at_ms: string }>(
      `select (extract(epoch from resume_at) * 1000)::bigint as resume_at_ms
         from workflow.workflow_waits where tenant_id = $1 and run_id = $2`,
      [TENANT, runId],
    );

    // Each timestamp the server stamped is the time it was written.
    for (const createdAt of [run.createdAt, wait?.createdAt]) {
      expect(createdAt).toBeInstanceOf(Date);
      expect((createdAt as Date).getTime()).toBeGreaterThanOrEqual(before - 1_000);
      expect((createdAt as Date).getTime()).toBeLessThanOrEqual(after + 1_000);
    }
    // And the stored wake-up is the one the runtime asked for, in UTC.
    expect(Number(rows[0]?.resume_at_ms)).toBe(resumeAt.getTime());
  }

  test("stamps the time it writes, on a pool it opens itself", async () => {
    const world = createWorld({
      connectionString: shanghaiUrl,
      tenantId: TENANT,
      deploymentId: "dep_utc",
    });
    worlds.push(world);
    await expectTimestampsHold(world);
  });

  test("stamps the time it writes, on a pool the host passes in", async () => {
    const pool = new Pool({ connectionString: shanghaiUrl, max: 2 });
    pools.push(pool);
    const world = createWorld({ pool, tenantId: TENANT, deploymentId: "dep_utc" });
    worlds.push(world);
    await expectTimestampsHold(world);
  });
});

/**
 * A connection the server drops must not end the process. Without an `error`
 * listener the pool, or the client a query holds, rethrows it from the
 * EventEmitter as an uncaught exception, which fails this run.
 */
describe.skipIf(!testUrl)("a World pool whose connection the server drops", () => {
  let admin: Pool;
  const pools: Pool[] = [];

  beforeAll(() => {
    admin = new Pool({ connectionString: testUrl, max: 1 });
  });

  afterAll(async () => {
    await Promise.all(pools.map(async (pool) => await pool.end().catch(() => {})));
    await admin?.end().catch(() => {});
  });

  async function terminate(pid: number): Promise<void> {
    await admin.query("select pg_terminate_backend($1)", [pid]);
  }

  test("drops an idle connection and keeps serving", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const pool = prepareWorldPool(new Pool({ connectionString: testUrl, max: 1 }));
      pools.push(pool);
      const { rows } = await pool.query<{ pid: number }>("select pg_backend_pid() as pid");
      const dropped = new Promise((resolve) => pool.once("error", resolve));
      await terminate(rows[0]!.pid);
      await dropped;

      const again = await pool.query<{ pid: number }>("select pg_backend_pid() as pid");
      expect(again.rows[0]?.pid).not.toBe(rows[0]?.pid);
      expect(warn).toHaveBeenCalledWith(expect.stringMatching(/idle database connection failed/));
    } finally {
      warn.mockRestore();
    }
  });

  test("fails the query on a held connection without ending the process", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const pool = prepareWorldPool(new Pool({ connectionString: testUrl, max: 1 }));
      pools.push(pool);
      const client = await pool.connect();
      const { rows } = await client.query<{ pid: number }>("select pg_backend_pid() as pid");
      const dropped = new Promise((resolve) => client.once("error", resolve));
      await terminate(rows[0]!.pid);
      await dropped;
      await expect(client.query("select 1")).rejects.toThrow();
      client.release(true);

      expect(warn).toHaveBeenCalledWith(expect.stringMatching(/database connection failed/));
      const again = await pool.query("select 1 as ok");
      expect(again.rows[0]).toEqual({ ok: 1 });
    } finally {
      warn.mockRestore();
    }
  });

  test("leaves a host pool's own error handling alone", async () => {
    const pool = new Pool({ connectionString: testUrl, max: 1 });
    pools.push(pool);
    const hostErrors: Error[] = [];
    pool.on("error", (error) => hostErrors.push(error));
    prepareWorldPool(pool);
    expect(pool.listenerCount("error")).toBe(1);

    const { rows } = await pool.query<{ pid: number }>("select pg_backend_pid() as pid");
    const dropped = new Promise((resolve) => pool.once("error", resolve));
    await terminate(rows[0]!.pid);
    await dropped;
    expect(hostErrors).toHaveLength(1);
  });
});
