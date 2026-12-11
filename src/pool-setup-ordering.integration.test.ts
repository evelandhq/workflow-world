import { Pool } from "pg";
import { afterAll, describe, expect, test } from "vitest";
import { prepareWorldPool } from "./pool-setup.js";

/**
 * The session's `SET TIME ZONE` must finish before the pool hands a new
 * connection out. Sent from the `connect` event instead, it is still running
 * when the caller's first query arrives, and pg queues that query behind it:
 * a pattern pg 8 warns about and pg 9 removes.
 *
 * In a file of its own because pg emits that deprecation once per process,
 * and vitest gives each file a fresh one.
 *
 * Set `WORKFLOW_WORLD_TEST_URL` to a scratch database to run it.
 */
const testUrl = process.env.WORKFLOW_WORLD_TEST_URL;

describe.skipIf(!testUrl)("a new World connection", () => {
  const pools: Pool[] = [];

  afterAll(async () => {
    await Promise.all(pools.map(async (pool) => await pool.end().catch(() => {})));
  });

  test("is in UTC before its first query, with nothing queued behind the SET", async () => {
    const warnings: string[] = [];
    const onWarning = (warning: Error) => warnings.push(warning.message);
    process.on("warning", onWarning);
    try {
      const url = new URL(testUrl!);
      url.searchParams.set("options", "-c TimeZone=Asia/Shanghai");
      const pool = prepareWorldPool(new Pool({ connectionString: url.toString(), max: 2 }));
      pools.push(pool);

      const results = await Promise.all([
        pool.query<{ zone: string }>("select current_setting('TimeZone') as zone"),
        pool.query<{ zone: string }>("select current_setting('TimeZone') as zone"),
      ]);
      // Warnings are emitted on the next tick.
      await new Promise((resolve) => setImmediate(resolve));

      expect(results.map((result) => result.rows[0]?.zone)).toEqual(["UTC", "UTC"]);
      expect(warnings.filter((message) => /already executing a query/.test(message))).toEqual([]);
    } finally {
      process.off("warning", onWarning);
    }
  });

  test("runs a host pool's own onConnect after the SET", async () => {
    const seen: string[] = [];
    const pool = new Pool({
      connectionString: testUrl,
      max: 1,
      onConnect: async (client) => {
        const { rows } = await client.query<{ zone: string }>(
          "select current_setting('TimeZone') as zone",
        );
        seen.push(rows[0]!.zone);
      },
    });
    pools.push(pool);
    prepareWorldPool(pool);

    await pool.query("select 1");
    expect(seen).toEqual(["UTC"]);
  });
});
