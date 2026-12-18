import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import {
  dropTenantPartitions,
  ensureTenantPartitions,
  resolveMigrationsDir,
  runMigrations,
} from "./migrate.js";
import { EXPIRED_STREAM_VICTIMS, TERMINAL_STREAM_VICTIMS } from "./retention.js";

const testUrl = process.env.WORKFLOW_WORLD_TEST_URL;
const suffix = `${String(process.pid)}${Date.now().toString(36)}`;
const TENANT = `p_stream_plan_${suffix}`;

type PlanNode = {
  "Node Type": string;
  "Relation Name"?: string;
  "Parent Relationship"?: string;
  Plans?: PlanNode[];
};

const JOINS = new Set(["Nested Loop", "Hash Join", "Merge Join"]);

// The sweeps rely on the shape of the statement, not on the planner's cost
// estimates, to look chunks up one run at a time: in production the planner
// preferred hash-joining the whole chunk partition. Disabling nested loops
// makes it prefer any other join it can build; the chunk lookup must still sit
// on the inner side of a nested loop, because the statement leaves no other.
describe.skipIf(!testUrl)("stream retention plans", () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: testUrl, max: 2 });
    await runMigrations(pool, { migrationsDir: resolveMigrationsDir() });
    await ensureTenantPartitions(pool, TENANT);
  }, 60_000);

  afterAll(async () => {
    await dropTenantPartitions(pool, TENANT).catch(() => {});
    await pool?.end().catch(() => {});
  });

  test.each([
    ["expired", EXPIRED_STREAM_VICTIMS, [50_000, "-infinity", "", ""]],
    ["terminal", TERMINAL_STREAM_VICTIMS, [50_000, "-infinity", "", "", 86_400_000]],
  ])("the %s sweep reads chunks per run whatever the planner prefers", async (_, sql, params) => {
    const client = await pool.connect();
    try {
      await client.query("begin");
      await client.query("set local enable_nestloop = off");
      const { rows } = await client.query<{ "QUERY PLAN": [{ Plan: PlanNode }] }>(
        `explain (format json) ${sql}`,
        params,
      );
      const chunkScans = pathsTo(
        rows[0]!["QUERY PLAN"][0].Plan,
        (node) => node["Relation Name"]?.startsWith("workflow_stream_chunks") === true,
      );

      expect(chunkScans.length).toBeGreaterThan(0);
      for (const path of chunkScans) expect(enclosingJoin(path)).toEqual(["Nested Loop", "Inner"]);
    } finally {
      await client.query("rollback").catch(() => {});
      client.release();
    }
  });
});

/** Every root-to-node path that ends at a node matching `match`. */
function pathsTo(root: PlanNode, match: (node: PlanNode) => boolean): PlanNode[][] {
  const found: PlanNode[][] = [];
  const visit = (node: PlanNode, path: PlanNode[]) => {
    const here = [...path, node];
    if (match(node)) found.push(here);
    for (const child of node.Plans ?? []) visit(child, here);
  };
  visit(root, []);
  return found;
}

/** The nearest join above the path's last node, and which side of it the node is on. */
function enclosingJoin(path: PlanNode[]): [string, string | undefined] | undefined {
  for (let index = path.length - 2; index >= 0; index -= 1) {
    const node = path[index]!;
    if (JOINS.has(node["Node Type"])) {
      return [node["Node Type"], path[index + 1]!["Parent Relationship"]];
    }
  }
  return undefined;
}
