import type { ClientBase, Pool, PoolClient } from "pg";

/**
 * What every pool the World and the dispatcher run queries on needs, whether
 * they opened it or a host passed it in. Attached once per pool; returns the
 * pool.
 *
 * **Every session uses UTC**, whatever TimeZone the server, database or role
 * sets. The World's timestamp columns are `timestamp without time zone`.
 * `now()` defaults write the session's wall time into them, Drizzle reads them
 * back as UTC, and raw SQL compares them with `now()`. All three agree only in
 * a UTC session. In any other session each `createdAt` comes back shifted by
 * the offset, and because the runtime derives workflow time from event
 * timestamps, every durable sleep resumes that much late (east of UTC) or
 * early (west of it). The `SET` runs from the pool's `onConnect` hook, which
 * the pool awaits before it hands a new connection out, so it has finished
 * before the first query arrives; a host's own `onConnect` runs after it. A pg
 * older than 8.23 ignores the hook, and there the `connect` event sends the
 * `SET` instead, ahead of the first query in the client's queue. Connections a
 * host's pool opened before the World was created are not reset.
 *
 * **Connection errors are handled.** Without an `error` listener, a connection
 * the server drops while it sits idle in the pool, or while a query holds it,
 * is rethrown by the EventEmitter and ends the process. `pg` already discards
 * the connection and fails the query that held it, so the listeners only log.
 * A host that passes a pool with its own `error` listener keeps its own
 * handling. graphile-worker warns about a pool without these listeners, and
 * installs its own, in every process that starts a World.
 */
const prepared = new WeakSet<Pool>();
/** Connections whose `SET` ran from `onConnect`. */
const inUtc = new WeakSet<ClientBase>();

export const UTC_SESSION_STATEMENT = "SET TIME ZONE 'UTC'";

export function prepareWorldPool(pool: Pool): Pool {
  if (prepared.has(pool)) return pool;
  prepared.add(pool);
  const handleErrors = pool.listenerCount("error") === 0;
  if (handleErrors) {
    pool.on("error", (error) => {
      console.warn(`[workflow-world] idle database connection failed: ${error.message}`);
    });
  }

  // A failed SET fails the connection: the pool ends it and the caller's
  // request for one fails, rather than running in the server's time zone.
  const hostOnConnect = pool.options.onConnect;
  pool.options.onConnect = async (client) => {
    await client.query(UTC_SESSION_STATEMENT);
    inUtc.add(client);
    await hostOnConnect?.(client);
  };

  pool.on("connect", (client: PoolClient) => {
    if (handleErrors) {
      client.on("error", (error) => {
        console.warn(`[workflow-world] database connection failed: ${error.message}`);
      });
    }
    if (!inUtc.has(client)) {
      // A pg without `onConnect`. A failed SET leaves this one connection in
      // the server's time zone; a query on a broken connection fails anyway.
      client.query(UTC_SESSION_STATEMENT).catch(() => {});
    }
  });
  return pool;
}
