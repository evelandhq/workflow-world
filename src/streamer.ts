/**
 * Multi-tenant port of `@workflow/world-postgres`'s streamer.
 *
 * Two things change from upstream: every chunk row is scoped to the ambient
 * tenant, and the LISTEN/NOTIFY channel is derived per tenant rather than being
 * the single global `workflow_event_chunk` topic.
 */
import { EventEmitter } from "node:events";
import type {
  GetChunksOptions,
  StreamChunksResponse,
  Streamer,
  StreamInfoResponse,
} from "@workflow/world";
import { and, asc, desc, eq, gt, lt, lte, sql } from "drizzle-orm";
import { unionAll } from "drizzle-orm/pg-core";
import type { Pool } from "pg";
import { incrementBase32, monotonicFactory, TIME_LEN } from "ulid";
import * as z from "zod";
import { type Drizzle, Schema } from "./drizzle/index.js";
import { packStreamChunks, unpackStreamRow } from "./stream-blocks.js";
import type { SharedListener } from "./listener.js";
import { tenantStreamChannel } from "./tenant.js";

const StreamPublishMessage = z.object({
  streamId: z.string(),
  chunkId: z.templateLiteral(["chnk_", z.string()]),
});

/**
 * Physical rows a reader takes in at a time. This is what a reader nobody reads
 * from holds, however long its stream grows: a page of single-chunk rows is a
 * few kilobytes, and one of full blocks (`DEFAULT_STREAM_BLOCK_BYTES` each) is
 * the ceiling.
 */
const READ_PAGE_ROWS = 128;

/** Rows a reader steps over at a time on its way to a start index; no data is read. */
const SKIP_PAGE_ROWS = 5000;

/**
 * Class of the advisory locks that order the writes to one stream. It keeps
 * them apart from any other two-key advisory lock on the database.
 */
const STREAM_LOCK_CLASS = 0x5753_7472;

/**
 * The second key of a stream's lock: a 32-bit FNV-1a hash of its tenant and
 * name, as a signed `int4`. Two streams that hash alike only wait for each
 * other's writes.
 */
function streamLockKey(tenantId: string, name: string): number {
  let hash = 0x811c9dc5;
  for (const char of Buffer.from(`${tenantId}\u0000${name}`, "utf8")) {
    hash = Math.imul(hash ^ char, 0x01000193);
  }
  return hash | 0;
}

type ChunkId = `chnk_${string}`;

export type PostgresStreamer = Streamer & {
  /** Stops waking readers. The LISTEN connection is the World's to close. */
  close(): Promise<void>;
};

export function createStreamer(
  pool: Pool,
  drizzle: Drizzle,
  tenantId: string,
  listener: SharedListener,
): PostgresStreamer {
  const ulid = monotonicFactory();
  // A notification carries no data: it wakes the readers of that stream, and
  // each reads on from its own position when its consumer asks for more.
  const events = new EventEmitter<{
    [key: `strm:${string}`]: [];
  }>();
  const { streams } = Schema;
  const genChunkId = () => `chnk_${ulid()}` as const;

  // One channel per tenant. Upstream uses a single global
  // `workflow_event_chunk` topic, which was harmless when each project had
  // its own database; here it would broadcast every chunk of every run to
  // every agent on the platform.
  const STREAM_TOPIC = tenantStreamChannel(tenantId);

  // On the World's one LISTEN connection. A notification sent while it was
  // down is lost, and a reader would then wait for ever on a chunk or an EOF
  // already written, so a reconnect wakes every reader: each reads on from its
  // own position, which surfaces exactly what it missed (upstream re-reads
  // its active streams the same way). A drop alone ends no reader.
  let closed = false;
  void listener
    .listen(STREAM_TOPIC, {
      onPayload(msg) {
        if (closed) return;
        const parsed = StreamPublishMessage.parse(JSON.parse(msg));
        events.emit(`strm:${parsed.streamId}`);
      },
      onReconnect() {
        if (closed) return;
        for (const key of events.eventNames()) events.emit(key);
      },
    })
    // The listener retries on its own, and a reader reads before it waits.
    .catch(() => {});

  const notifyStream = async (payload: string) => {
    await pool.query("SELECT pg_notify($1, $2)", [STREAM_TOPIC, payload]);
  };

  // Helper to convert chunk to Buffer
  const toBuffer = (chunk: string | Uint8Array): Buffer =>
    !Buffer.isBuffer(chunk) ? Buffer.from(chunk) : chunk;

  /**
   * `count` increasing chunk ids above `head`: fresh ones when this process's
   * clock is past it, otherwise `head`'s timestamp with its random part
   * incremented, as a monotonic ULID generator does within one millisecond.
   */
  const chunkIdsAfter = (head: string | undefined, count: number): ChunkId[] => {
    const fresh = Array.from({ length: count }, genChunkId);
    if (head === undefined || fresh[0]! > head) return fresh;
    const last = head.slice("chnk_".length);
    const time = last.slice(0, TIME_LEN);
    let random = last.slice(TIME_LEN);
    return Array.from({ length: count }, (): ChunkId => {
      random = incrementBase32(random);
      return `chnk_${time}${random}`;
    });
  };

  // Writes to one stream from this World run one at a time, in call order.
  // Without it, concurrent writes would take the stream's lock in whatever
  // order their connections reached the database.
  const writeQueues = new Map<string, Promise<void>>();
  const inCallOrder = (name: string, task: () => Promise<void>): Promise<void> => {
    const run = (writeQueues.get(name) ?? Promise.resolve()).then(task);
    const tail = run.catch(() => {});
    writeQueues.set(name, tail);
    void tail.then(() => {
      if (writeQueues.get(name) === tail) writeQueues.delete(name);
    });
    return run;
  };

  /**
   * Appends `count` chunks to a stream, as the physical rows `rowsFor` makes of
   * their ids.
   *
   * Ids order a stream, and a live reader reads on from the last id it
   * delivered, so a chunk must commit after every chunk with a lower id. Ids
   * taken before the insert do not guarantee that once a stream has two
   * writers, whether two steps in one process or two processes with their own
   * clocks: the lower id can commit second, and a live reader never sees it
   * although `getChunks` returns it.
   *
   * So a write takes the stream's lock, held until it commits, and only then
   * takes ids above the stream's highest (upstream world-postgres's
   * `appendChunks`). Under the lock, commit order is id order.
   *
   * The NOTIFY follows the commit rather than joining the transaction, as
   * upstream's does. Committing one takes a lock shared by the whole database,
   * which here would queue every tenant's stream writes behind each other's
   * flush, and it only wakes readers, which read in id order.
   */
  const append = (
    _runId: string | Promise<string>,
    name: string,
    count: number,
    rowsFor: (
      chunkIds: ChunkId[],
    ) => Omit<typeof streams.$inferInsert, "tenantId" | "streamId" | "runId">[],
  ): Promise<void> =>
    inCallOrder(name, async () => {
      // Await runId if it's a promise to ensure proper flushing
      const runId = await _runId;
      const written = await drizzle.transaction(
        async (tx) => {
          await tx.execute(
            sql`select pg_advisory_xact_lock(${STREAM_LOCK_CLASS}::int, ${streamLockKey(tenantId, name)}::int)`,
          );
          // A statement of its own: its snapshot must follow the lock.
          const [head] = await tx
            .select({ id: sql<string>`coalesce(${streams.lastChunkId}, ${streams.chunkId})` })
            .from(streams)
            .where(and(eq(streams.tenantId, tenantId), eq(streams.streamId, name)))
            .orderBy(desc(streams.chunkId))
            .limit(1);
          const rows = rowsFor(chunkIdsAfter(head?.id, count));
          await tx
            .insert(streams)
            .values(rows.map((row) => ({ ...row, tenantId, streamId: name, runId })));
          return rows;
        },
        { isolationLevel: "read committed" },
      );
      for (const { chunkId } of written) {
        await notifyStream(
          JSON.stringify(StreamPublishMessage.encode({ chunkId, streamId: name })),
        );
      }
    });

  /**
   * The chunk id of the first EOF row, if one has been written. A producer that
   * retries a terminal write (lost ACK, overlapping attempts) can append data
   * and EOF rows after it; every read path stops at the first EOF so those rows
   * never surface as live data or inflate a count.
   */
  const findFirstEofChunkId = async (name: string): Promise<`chnk_${string}` | null> => {
    const [row] = await drizzle
      .select({ chunkId: streams.chunkId })
      .from(streams)
      .where(and(eq(streams.tenantId, tenantId), eq(streams.streamId, name), eq(streams.eof, true)))
      .orderBy(asc(streams.chunkId))
      .limit(1);
    return row?.chunkId ?? null;
  };

  const readInfo = async (name: string): Promise<StreamInfoResponse> => {
    const firstEofChunkId = await findFirstEofChunkId(name);
    const [countResult] = await drizzle
      .select({
        count: sql<number>`coalesce(sum(coalesce(${streams.chunkCount}, 1)), 0)`,
      })
      .from(streams)
      .where(
        and(
          eq(Schema.streams.tenantId, tenantId),
          and(eq(streams.streamId, name), eq(streams.eof, false)),
          ...(firstEofChunkId ? [lt(streams.chunkId, firstEofChunkId)] : []),
        ),
      );

    const dataCount = Number(countResult?.count ?? 0);

    return {
      tailIndex: dataCount - 1,
      done: firstEofChunkId !== null,
    };
  };

  return {
    streams: {
      async write(_runId: string | Promise<string>, name: string, chunk: string | Uint8Array) {
        await append(_runId, name, 1, ([chunkId]) => [
          {
            chunkId: chunkId!,
            chunkData: toBuffer(chunk),
            eof: false,
            codecVersion: 1,
            chunkCount: 1,
            lastChunkId: chunkId!,
          },
        ]);
      },

      async writeMulti(
        _runId: string | Promise<string>,
        name: string,
        chunks: (string | Uint8Array)[],
      ) {
        if (chunks.length === 0) return;
        // One physical row and one NOTIFY per block, while the reader expands
        // the original logical chunks at the public boundary.
        await append(_runId, name, chunks.length, (chunkIds) =>
          packStreamChunks(
            chunks.map((chunk, index) => ({ id: chunkIds[index]!, data: toBuffer(chunk) })),
          ).map((block) => ({
            chunkId: block.firstChunkId,
            chunkData: block.data,
            eof: false,
            codecVersion: block.codecVersion,
            chunkCount: block.chunkCount,
            lastChunkId: block.lastChunkId,
          })),
        );
      },

      async close(_runId: string | Promise<string>, name: string): Promise<void> {
        await append(_runId, name, 1, ([chunkId]) => [
          { chunkId: chunkId!, chunkData: Buffer.from([]), eof: true },
        ]);
      },

      async getChunks(
        _runId: string,
        name: string,
        options?: GetChunksOptions,
      ): Promise<StreamChunksResponse> {
        const limit = options?.limit ?? 100;

        let cursorChunkId: string | null = null;
        let baseIndex = 0;
        if (options?.cursor) {
          try {
            const decoded = JSON.parse(Buffer.from(options.cursor, "base64").toString("utf8"));
            if (typeof decoded.c === "string" && decoded.c.startsWith("chnk_")) {
              cursorChunkId = decoded.c;
            }
            if (Number.isSafeInteger(decoded.i) && decoded.i >= 0) baseIndex = decoded.i;
          } catch {
            // Invalid cursor, start from beginning
          }
        }

        const physicalSelection = {
          chunkId: streams.chunkId,
          lastChunkId: streams.lastChunkId,
          chunkCount: streams.chunkCount,
          codecVersion: streams.codecVersion,
          data: streams.chunkData,
          eof: streams.eof,
        };

        const firstEofChunkId = await findFirstEofChunkId(name);

        // One physical row yields at least one logical chunk, so `limit + 1`
        // rows are sufficient even when the cursor starts inside a block.
        const rows = await drizzle
          .select(physicalSelection)
          .from(streams)
          .where(
            and(
              eq(streams.tenantId, tenantId),
              eq(streams.streamId, name),
              eq(streams.eof, false),
              ...(firstEofChunkId ? [lt(streams.chunkId, firstEofChunkId)] : []),
              ...(cursorChunkId
                ? [sql`coalesce(${streams.lastChunkId}, ${streams.chunkId}) > ${cursorChunkId}`]
                : []),
            ),
          )
          .orderBy(asc(streams.chunkId))
          .limit(limit + 1);

        // Stored bytes are handed through verbatim: eve writes delta-only
        // appends, so there is no snapshot to rebuild and no accumulator state
        // to carry across pages.
        const logicalRows = rows
          .flatMap(unpackStreamRow)
          .filter((chunk) => !cursorChunkId || chunk.id > cursorChunkId);
        const hasMore = logicalRows.length > limit;
        const pageRows = logicalRows.slice(0, limit);
        const chunks = pageRows.map((row, index) => ({
          index: baseIndex + index,
          data: new Uint8Array(row.data),
        }));

        const nextCursor =
          hasMore && pageRows.length > 0
            ? Buffer.from(
                JSON.stringify({
                  c: pageRows.at(-1)!.id,
                  i: baseIndex + pageRows.length,
                }),
              ).toString("base64")
            : null;

        return {
          data: chunks,
          cursor: nextCursor,
          hasMore,
          done: firstEofChunkId !== null,
        };
      },

      async getInfo(_runId: string, name: string): Promise<StreamInfoResponse> {
        return readInfo(name);
      },

      async get(
        _runId: string,
        name: string,
        startIndex?: number,
      ): Promise<ReadableStream<Uint8Array>> {
        const key = `strm:${name}` as const;
        // The reader's position: the id of the last logical chunk it has seen.
        let lastChunkId: "" | `chnk_${string}` = "";
        let offset = startIndex ?? 0;
        let closed = false;
        // The last read came up short of a page, so there is nothing more to
        // read until a notification says so.
        let drained = false;
        // A notification that arrives while a page is being read must not be
        // lost: it is checked before the reader waits.
        let notified = false;
        let wake: (() => void) | undefined;

        const onNotify = () => {
          notified = true;
          wake?.();
        };
        // The listener holds this reader and whatever is still queued on it, so
        // it goes as soon as the reader is finished: at the first EOF, on
        // cancel, and on a failed read.
        const stop = () => {
          closed = true;
          events.off(key, onNotify);
          wake?.();
        };

        const head = {
          chunkId: streams.chunkId,
          lastChunkId: streams.lastChunkId,
          chunkCount: streams.chunkCount,
          codecVersion: streams.codecVersion,
          eof: streams.eof,
        };
        const scope = and(eq(streams.tenantId, tenantId), eq(streams.streamId, name));

        /**
         * The rows holding the chunks after the reader's position, in order.
         *
         * Both branches are index lookups, so a read costs the same far into a
         * long stream as at its start. The first is the block the position
         * falls inside, which exists once maintenance has packed the rows the
         * reader was part-way through; the second is every row after.
         */
        const rowsAfter = async (limit: number, withData: boolean) => {
          const columns = {
            ...head,
            data: withData ? sql<Buffer>`${streams.chunkData}` : sql<Buffer>`''::bytea`,
          };
          const position = lastChunkId;
          const following = drizzle
            .select(columns)
            .from(streams)
            .where(and(scope, ...(position ? [gt(streams.chunkId, position)] : [])))
            .orderBy(asc(streams.chunkId))
            .limit(limit);
          if (!position) return following;
          // The one row that can hold the position is the first whose last id
          // is past it. Naming that row first keeps this a point lookup: left
          // to a filter, the scan runs on through every later block when no
          // row holds the position, which is the usual case.
          const candidate = sql`(
            select ${streams.chunkId} from ${streams}
             where ${scope} and ${streams.eof} = false and ${streams.lastChunkId} > ${position}
             order by ${streams.lastChunkId} limit 1)`;
          const holding = drizzle
            .select(columns)
            .from(streams)
            .where(
              and(scope, sql`${streams.chunkId} = ${candidate}`, lte(streams.chunkId, position)),
            );
          const rows = await unionAll(holding, following);
          return rows.sort((a, b) => (a.chunkId < b.chunkId ? -1 : 1));
        };

        return new ReadableStream<Uint8Array>({
          async start() {
            events.on(key, onNotify);
            if (offset >= 0) return;
            try {
              // Counted up to the first EOF only, matching `getInfo`.
              const { tailIndex } = await readInfo(name);
              offset = Math.max(0, tailIndex + 1 + offset);
            } catch (error) {
              stop();
              throw error;
            }
          },
          // Chunks are read when the consumer has room for them, one page at a
          // time. Pushing every notified chunk into the queue instead keeps the
          // rest of the stream in memory for a consumer that is slow or gone.
          async pull(controller) {
            try {
              while (!closed) {
                if (drained && !notified) {
                  await new Promise<void>((resolve) => {
                    wake = resolve;
                  });
                  wake = undefined;
                  continue;
                }
                notified = false;

                // Whole rows before the start index are stepped over by their
                // counts, so resuming far into a stream does not read it all.
                while (offset > 0) {
                  const heads = await rowsAfter(SKIP_PAGE_ROWS, false);
                  if (closed) return;
                  let skipped = 0;
                  for (const row of heads) {
                    const count = row.chunkCount ?? 1;
                    // Left to the read below: it closes at an EOF, and counts
                    // chunk by chunk in a block the position or the start
                    // index falls inside.
                    if (row.eof || row.chunkId <= lastChunkId || count > offset) break;
                    offset -= count;
                    lastChunkId = row.lastChunkId ?? row.chunkId;
                    skipped++;
                  }
                  if (skipped < SKIP_PAGE_ROWS) break;
                }

                const rows = await rowsAfter(READ_PAGE_ROWS, true);
                if (closed) return;
                drained = rows.length < READ_PAGE_ROWS;

                let delivered = false;
                for (const row of rows) {
                  const chunks = row.eof
                    ? [{ id: row.chunkId, data: row.data, eof: true }]
                    : unpackStreamRow(row).map((chunk) => ({ ...chunk, eof: false }));
                  for (const chunk of chunks) {
                    // already sent or out of order
                    if (lastChunkId >= chunk.id) continue;
                    lastChunkId = chunk.id;
                    // Nothing after the first EOF is delivered: a retried
                    // terminal write can append data and EOF rows after it.
                    if (chunk.eof) {
                      stop();
                      controller.close();
                      return;
                    }
                    if (offset > 0) {
                      offset--;
                      continue;
                    }
                    if (chunk.data.byteLength) {
                      controller.enqueue(new Uint8Array(chunk.data));
                      delivered = true;
                    }
                  }
                }
                if (delivered) return;
              }
            } catch (error) {
              stop();
              throw error;
            }
          },
          cancel() {
            stop();
          },
        });
      },

      async list(runId: string): Promise<string[]> {
        // Query distinct stream IDs associated with the runId
        const results = await drizzle
          .selectDistinct({ streamId: streams.streamId })
          .from(streams)
          .where(and(eq(Schema.streams.tenantId, tenantId), eq(streams.runId, runId)));

        return results.map((r) => r.streamId);
      },
    },

    async close() {
      closed = true;
    },
  };
}
