/**
 * Multi-tenant port of `@workflow/world-postgres`'s storage layer.
 *
 * The event-sourcing logic is upstream's and is kept deliberately close to the
 * original so that upstream fixes remain easy to follow across versions. What
 * changes here is tenancy: every read, write and prepared statement is scoped
 * to the ambient `tenantId`, because all projects now share one database
 * instead of getting one database each.
 *
 * `hooks.getByToken` deserves a note. The design sketch expected it to read the
 * tenant out of the row it found, since a token is its only input. That is not
 * what this does: a world instance always runs inside one deployment and
 * therefore has an ambient tenant, so the lookup is scoped by tenant *and*
 * token. Guessing another tenant's token then resolves to nothing rather than
 * to their hook.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import {
  EntityConflictError,
  HookForceClaimedError,
  HookNotFoundError,
  InBandSupersededError,
  RunExpiredError,
  RunNotSupportedError,
  START_HOOK_ADMISSION_REJECTED,
  TooEarlyError,
  WorkflowRunNotFoundError,
  WorkflowWorldError,
} from "@workflow/errors";
import type {
  AnyEventRequest,
  AttributeChange,
  CreateEventParams,
  Event,
  EventResult,
  EventsResolveData,
  ExperimentalSetAttributesResult,
  GetEventParams,
  Hook,
  HookClaimedFrom,
  ListEventsParams,
  ListHooksParams,
  PaginatedResponse,
  ResolveData,
  SerializedData,
  StartHook,
  Step,
  StepWithoutData,
  Storage,
  Wait,
  WorkflowRun,
  WorkflowRunWithoutData,
} from "@workflow/world";
import {
  ATTRIBUTE_MAX_PER_RUN,
  AttributeValidationError,
  BaseEventSchema,
  EVENT_ID_BODY_LENGTH,
  EVENT_ID_PREFIX,
  EventSchema,
  eventIdToSlot,
  FIRST_EVENT_SLOT,
  HookSchema,
  isChildEntityCreationEvent,
  isChildEntityCreationEventType,
  isHookEventRequiringExistence,
  isStartHookId,
  isTerminalRunEventType,
  isTerminalStepStatus,
  isTerminalWorkflowRunStatus,
  purgesUserDataOnFinish,
  requiresNewerWorld,
  SPEC_VERSION_LEGACY,
  SPEC_VERSION_ENV_VAR,
  SPEC_VERSION_MAX_SUPPORTED,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM,
  StepSchema,
  slotToEventId,
  stripEventDataRefs,
  TERMINAL_STEP_STATUSES,
  TERMINAL_WORKFLOW_RUN_STATUSES,
  validateAttributeChanges,
  validateUlidTimestamp,
  WorkflowRunSchema,
} from "@workflow/world";
import {
  and,
  asc,
  desc,
  eq,
  exists,
  gt,
  inArray,
  isNull,
  lt,
  lte,
  notExists,
  notInArray,
  or,
  type Placeholder,
  type SQL,
  sql,
} from "drizzle-orm";
import { encode as cborEncode } from "cbor-x";
import { monotonicFactory } from "ulid";
import { z } from "zod/v4";
import { type Drizzle, Schema } from "./drizzle/index.js";
import {
  HOOK_RESUME_UNIQUE,
  HOOK_TOKEN_CLAIM_UNIQUE,
  type SerializedContent,
} from "./drizzle/schema.js";
import { deliveryInFlight } from "./delivery-liveness.js";
import { purgeRunUserDataIfZeroRetention } from "./run-data-purge.js";
import { type RunEventsFeed, withRunEventFeed } from "./run-events.js";
import { resolveRunRetentionForCreation } from "./run-retention-resolution.js";
import {
  admittedStartHook,
  assertStartHookAdmissible,
  decideStartHookAdmission,
  runStartHook,
  type StartHookDecision,
  type StartHookTx,
  startHookConflict,
} from "./start-hook.js";
import { dedupIndexName, resumeDedupIndexName } from "./tenant.js";
import { compact } from "./util.js";

/**
 * Every by-token lookup goes through this predicate so it can use the
 * `(tenant_id, md5(token))` expression index. A plain btree
 * on the token column refused rows whose entry exceeded 2704 bytes, and a hook
 * token embeds a model-issued tool-call id that some providers pad with a
 * multi-kilobyte reasoning signature (eveland#521). The exact comparison stays
 * in the predicate so an md5 collision cannot resolve to a different token.
 */
function hookTokenEquals(token: string | Placeholder): SQL {
  return sql`md5(${Schema.hooks.token}) = md5(${token}) and ${Schema.hooks.token} = ${token}`;
}

/**
 * The refusal for a `hook_received` addressed to a hook that no longer exists
 * because another run took its token over (`createHook({ experimental_force:
 * true })`): a redirect, so `resumeHook()` follows the token to its new owner
 * instead of dropping the payload. `undefined` when the hook was not taken
 * over, and the caller answers not-found as before.
 *
 * The evidence is the hook's own `hook_disposed{forceClaimedBy}` row, which the
 * takeover writes into the hook's run. That the token now belongs to a hook
 * with a `claimedFrom` is not enough: a hook its run disposed itself may share
 * its token with a later owner that took it from somebody else. The error names
 * the token's current owner (the end of a chain of takeovers, `v -> c1 -> c2`),
 * falling back to the claimer the row names.
 *
 * A finished victim whose retained token was taken gets no row (it has no
 * reader to strand), so a delivery to it still answers not-found here -- or
 * `RunExpiredError` first -- and the runtime re-resolves the token itself from
 * the claimer's `Hook.claimedFrom`.
 *
 * Tenant-scoped like every read: the disposal row and the successor are looked
 * up in this tenant only, so a redirect can never name another tenant's run.
 */
async function forceClaimRefusal(
  db: Pick<Drizzle, "select">,
  tenantId: string,
  runId: string,
  hookId: string,
  eventData: unknown,
): Promise<HookForceClaimedError | undefined> {
  const [disposal] = await db
    .select({ eventData: Schema.events.eventData })
    .from(Schema.events)
    .where(
      and(
        eq(Schema.events.tenantId, tenantId),
        eq(Schema.events.runId, runId),
        eq(Schema.events.correlationId, hookId),
        eq(Schema.events.eventType, "hook_disposed"),
      ),
    )
    .limit(1);
  const disposalData = disposal?.eventData as
    | { token?: unknown; forceClaimedBy?: { runId?: unknown; hookId?: unknown } }
    | undefined;
  const claimedBy = disposalData?.forceClaimedBy;
  if (typeof claimedBy?.runId !== "string" || typeof claimedBy.hookId !== "string") {
    return undefined;
  }
  const requestToken = (eventData as { token?: unknown } | undefined)?.token;
  const token =
    typeof requestToken === "string"
      ? requestToken
      : typeof disposalData?.token === "string"
        ? disposalData.token
        : undefined;
  const [successor] =
    token === undefined
      ? []
      : await db
          .select({ runId: Schema.hooks.runId, hookId: Schema.hooks.hookId })
          .from(Schema.hooks)
          .where(and(eq(Schema.hooks.tenantId, tenantId), hookTokenEquals(token)))
          .limit(1);
  return new HookForceClaimedError(
    token ?? "",
    successor?.runId ?? claimedBy.runId,
    successor?.hookId ?? claimedBy.hookId,
  );
}

/**
 * Per-run event ceiling, reported on every `events.create` response that carries
 * a run. The runtime enforces it — `EventResult.maxEvents` is documented as
 * "server-owned max event count for the run (run-lifecycle responses); the
 * runtime enforces it" — and fails the run with `MAX_EVENTS_EXCEEDED` once the
 * loaded event count reaches the ceiling.
 *
 * A World that omits it leaves the runtime with no limit, so a runaway workflow
 * grows its event log without bound. Mirrors `@workflow/world-local`'s
 * `getMaxEventsPerRun`, including the 25,000 default, so the two agree.
 */
const DAY_MS = 24 * 60 * 60 * 1000;

/** Maximum slot collisions one insert retries before surfacing a 503. */
const SLOT_INSERT_MAX_ATTEMPTS = 40;
const SLOT_INSERT_IMMEDIATE_ATTEMPTS = 8;
const SLOT_INSERT_BASE_DELAY_MS = 2;
const SLOT_INSERT_MAX_DELAY_MS = 40;

/**
 * Slot retries must see rows committed since the transaction began. Declaring
 * READ COMMITTED explicitly prevents a database-level isolation override from
 * making every retry recompute the same occupied slot forever.
 */
const SLOT_INSERT_TRANSACTION = { isolationLevel: "read committed" as const };

function pgErrorOf(error: unknown): { code?: string; constraint?: string } {
  const direct = error as { code?: string; constraint?: string };
  if (direct?.code) return direct;
  return (error as { cause?: { code?: string; constraint?: string } })?.cause ?? {};
}

/**
 * Whether `error` is a second claim of a hook token: another
 * Hook or a start Hook admission committed its claim first.
 */
function isHookTokenClaimViolation(error: unknown): boolean {
  const pgErr = pgErrorOf(error);
  return pgErr.code === "23505" && pgErr.constraint === HOOK_TOKEN_CLAIM_UNIQUE;
}

type EventInsert = typeof Schema.events.$inferInsert;
type EventInsertDb = Pick<Drizzle, "insert">;
type EventFenceDb = Pick<Drizzle, "update" | "select">;

/**
 * Computes the next dense slot inside the INSERT that will occupy it.
 * Lexicographic order is numeric order because every slot body is fixed-width.
 */
function nextSlotId(tenantId: string, runId: string): SQL<string> {
  const bodyFrom = sql.raw(String(EVENT_ID_PREFIX.length + 1));
  const width = sql.raw(String(EVENT_ID_BODY_LENGTH));
  const noEvents = sql.raw(String(FIRST_EVENT_SLOT - 1));
  return sql<string>`${EVENT_ID_PREFIX} || lpad((coalesce((
    select cast(substring(prev.id from ${bodyFrom}) as bigint)
      from ${Schema.events} prev
     where prev.tenant_id = ${tenantId} and prev.run_id = ${runId}
     order by prev.id desc
     limit 1
  ), ${noEvents}) + 1)::text, ${width}, '0')`;
}

/** The id of the next event written to a run: its next slot. */
function allocateEventId(tenantId: string, runId: string): SQL<string> {
  return nextSlotId(tenantId, runId);
}

/*
 * The in-band writer fence (`capabilities.inBandFence`, World spec 9).
 *
 * `workflow_event_slots.seq_in_band` counts the positions accepted from
 * in-band writes (writes by the run's orchestrator), `run_created` included,
 * so a run starts at `IN_BAND_SEQ_AT_RUN_CREATION` (1). An in-band create is
 * accepted only when its `expectedSeqInBand` equals the count.
 *
 * Several event types update an entity row (the run's status or attributes, a
 * wait, a step, a hook) ahead of the event insert, so a fenced create runs in
 * one transaction that first locks the run's slots row (`SELECT ... FOR
 * UPDATE`) and compares the count: a stale writer is refused before it touches
 * any row, and of concurrent writers holding the same count only the first
 * through the lock writes anything; the others find the count moved. The
 * write's first slot-allocating insert for the run then advances the count in
 * the same transaction (`insertEventRow`), so a reader never sees the count
 * include an event it cannot list, and a create that appends nothing (a
 * duplicate answered with the existing event) leaves it alone. The lock is
 * held until commit, so the advance cannot miss; it is still conditional on
 * the expected count, which also covers a resilient `run_started` whose run,
 * and slots row, the same transaction creates.
 *
 * Only in-band writers take the lock: out-of-band writes move only the slot
 * counter and never wait on it. Upstream's world-postgres 5.1 does the same
 * with a CTE on the insert; holding the lock through the insert makes the
 * plain update enough here.
 */
type PendingFence = {
  tenantId: string;
  runId: string;
  expected: number;
  occurredAt?: Date;
  consumed: boolean;
};

const pendingFence = new AsyncLocalStorage<PendingFence>();

function supersededMessage(runId: string, expected: number, current: number | undefined) {
  return `In-band write on run ${runId} expected seqInBand ${String(expected)}, but the run is at ${current === undefined ? "unknown" : String(current)}. Another orchestrator wrote in-band events this one has not seen; stop writing and redeliver.`;
}

/** Advances the count for a fenced write's first allocated slot. */
async function advanceFence(db: EventFenceDb, fence: PendingFence): Promise<void> {
  const advanced = await db
    .update(Schema.eventSlots)
    .set({ seqInBand: sql`${Schema.eventSlots.seqInBand} + 1` })
    .where(
      and(
        eq(Schema.eventSlots.tenantId, fence.tenantId),
        eq(Schema.eventSlots.runId, fence.runId),
        eq(Schema.eventSlots.seqInBand, fence.expected),
      ),
    )
    .returning({ seqInBand: Schema.eventSlots.seqInBand });
  if (advanced.length > 0) return;
  const [current] = await db
    .select({ seqInBand: Schema.eventSlots.seqInBand })
    .from(Schema.eventSlots)
    .where(
      and(eq(Schema.eventSlots.tenantId, fence.tenantId), eq(Schema.eventSlots.runId, fence.runId)),
    )
    .limit(1);
  // No slots row: no run, so nothing to fence.
  if (!current) return;
  throw new InBandSupersededError(
    supersededMessage(fence.runId, fence.expected, current.seqInBand),
    { seqInBand: current.seqInBand },
  );
}

/**
 * Inserts an event and retries only primary-key collisions from concurrent slot
 * allocation. Other unique violations still surface to the correlated-event
 * dedup translator.
 *
 * The first slot-allocating insert of a fenced write for its own run advances
 * the run's in-band count (see the fence above) and takes the write's
 * `occurredAt` as its `createdAt`.
 */
async function insertEventRow(
  db: EventInsertDb,
  values: Omit<EventInsert, "eventId"> & { eventId: string | SQL<string> },
): Promise<{ eventId: string; createdAt: Date } | undefined> {
  const allocatesSlot = typeof values.eventId !== "string";
  const store = pendingFence.getStore();
  const fence =
    allocatesSlot &&
    store !== undefined &&
    !store.consumed &&
    store.tenantId === values.tenantId &&
    store.runId === values.runId
      ? store
      : undefined;
  if (fence?.occurredAt !== undefined) values = { ...values, createdAt: fence.occurredAt };
  for (let attempt = 0; ; attempt++) {
    const [row] = await db
      .insert(Schema.events)
      .values(values)
      .onConflictDoNothing({
        target: [Schema.events.tenantId, Schema.events.runId, Schema.events.eventId],
      })
      .returning({
        eventId: Schema.events.eventId,
        createdAt: Schema.events.createdAt,
      });
    if (row) {
      if (fence) {
        fence.consumed = true;
        await advanceFence(db as unknown as EventFenceDb, fence);
      }
      return row;
    }
    if (!allocatesSlot || attempt >= SLOT_INSERT_MAX_ATTEMPTS) {
      if (!allocatesSlot) return undefined;
      throw new WorkflowWorldError(
        `Could not allocate an event slot for run "${values.runId}" after ${String(SLOT_INSERT_MAX_ATTEMPTS)} attempts`,
        { status: 503 },
      );
    }
    if (attempt >= SLOT_INSERT_IMMEDIATE_ATTEMPTS) {
      const delay = Math.min(
        SLOT_INSERT_MAX_DELAY_MS,
        SLOT_INSERT_BASE_DELAY_MS * 2 ** (attempt - SLOT_INSERT_IMMEDIATE_ATTEMPTS),
      );
      await new Promise((resolve) => setTimeout(resolve, Math.random() * delay));
    }
  }
}

/** Opens a new run's slots row (its in-band count) and returns its first event id. */
async function openEventSlots(db: EventInsertDb, tenantId: string, runId: string): Promise<string> {
  await db.insert(Schema.eventSlots).values({ tenantId, runId }).onConflictDoNothing();
  return slotToEventId(FIRST_EVENT_SLOT);
}

/**
 * Creates a run together with its `run_created` event, or returns `undefined`
 * when the run already exists or `admit` declined to create it.
 *
 * One transaction, because the run row is what every other writer keys off: a
 * `run_started` that can see the row skips the resilient-start path and
 * allocates the next free slot. Committing the row before the event let another
 * replica's `run_started` take the first slot in between, after which the
 * fixed-slot `run_created` insert lost the collision and never landed — a run
 * whose log replay rejects with `has no "run_created" event`. Inside the
 * transaction the row, the slot marker and the first slot become visible
 * together, and a concurrent creator blocks on the row's primary key until they
 * do.
 */
async function insertRunWithCreatedEvent(
  drizzle: Drizzle,
  runValues: typeof Schema.runs.$inferInsert,
  event: Pick<EventInsert, "eventData" | "specVersion">,
  admit?: (tx: StartHookTx) => Promise<boolean>,
): Promise<{ run: typeof Schema.runs.$inferSelect; eventId: string; createdAt: Date } | undefined> {
  return drizzle.transaction(async (tx) => {
    // A start Hook candidate is decided in the transaction that would create
    // its run, so the decision, the start Hook and the run commit together (or
    // a refusal commits alone). `false` creates nothing.
    if (admit && !(await admit(tx))) return undefined;
    const [run] = await tx.insert(Schema.runs).values(runValues).onConflictDoNothing().returning();
    if (!run) return undefined;
    const eventId = await openEventSlots(tx, run.tenantId, run.runId);
    const [created] = await tx
      .insert(Schema.events)
      .values({
        tenantId: run.tenantId,
        runId: run.runId,
        eventId,
        eventType: "run_created",
        eventData: event.eventData,
        specVersion: event.specVersion,
      })
      .returning({ createdAt: Schema.events.createdAt });
    return { run, eventId, createdAt: created!.createdAt };
  }, SLOT_INSERT_TRANSACTION);
}

/** Returns the events occupying slots a stale writer skipped over. */
async function reportSkippedSlots(
  drizzle: Drizzle,
  tenantId: string,
  runId: string,
  committedEventId: string,
  askedFor: number,
  resolveData: EventsResolveData,
): Promise<{ events: Event[]; hasMore: boolean } | undefined> {
  const committedSlot = eventIdToSlot(committedEventId);
  if (committedSlot === null || askedFor < FIRST_EVENT_SLOT || committedSlot <= askedFor + 1) {
    return undefined;
  }
  const rows = await drizzle
    .select()
    .from(Schema.events)
    .where(
      and(
        eq(Schema.events.tenantId, tenantId),
        eq(Schema.events.runId, runId),
        gt(Schema.events.eventId, slotToEventId(askedFor)),
        lt(Schema.events.eventId, committedEventId),
      ),
    )
    .orderBy(Schema.events.eventId);
  const skipped = rows.map((row) => {
    return stripEventDataRefs(parseStoredEvent(row), resolveData);
  });
  return {
    events: skipped,
    hasMore: skipped.length < committedSlot - askedFor - 1,
  };
}

/**
 * Ceiling on how far ahead a caller may push a hook's token retention.
 *
 * A retained token keeps a row alive after its run has finished, so an unbounded
 * value is an unbounded lease on shared storage. Upstream's default is 30 days;
 * matched here so a workflow behaves the same on either world.
 */
function getHookRetentionLimitMs(): number {
  const days = Number(process.env.WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS ?? 30);
  if (!Number.isFinite(days) || days <= 0) {
    throw new WorkflowWorldError(
      "WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS must be a positive number",
      { status: 400 },
    );
  }
  return days * DAY_MS;
}

const DEFAULT_MAX_EVENTS_PER_RUN = 25_000;

function getMaxEventsPerRun(): number {
  const raw = process.env.WORKFLOW_MAX_EVENTS;
  const parsed = raw !== undefined ? Number(raw) : Number.NaN;
  return Number.isInteger(parsed) && parsed > 0 ? parsed : DEFAULT_MAX_EVENTS_PER_RUN;
}

/**
 * What is left of an event whose payload a `$retention: 0` purge cleared
 * (`run-data-purge.ts`): the envelope without `eventData`.
 */
const PurgedEventSchema = BaseEventSchema.extend({
  runId: z.string(),
  eventId: z.string(),
  createdAt: z.coerce.date(),
  resumeId: z.string().optional(),
});

/**
 * A stored event row as an `Event`.
 *
 * Most event types require `eventData`, and a zero-retention purge sets it to
 * NULL. Such a row reads back as its envelope rather than failing the whole
 * listing, the same shape `resolveData: 'none'` already hands out for an event
 * whose data was all refs. A row that still has its data parses exactly as
 * before.
 */
function parseStoredEvent(row: typeof Schema.events.$inferSelect): Event {
  const value = compact(row);
  if (value.eventData === undefined) {
    const parsed = EventSchema.safeParse(value);
    return parsed.success ? parsed.data : (PurgedEventSchema.parse(value) as Event);
  }
  return EventSchema.parse(value);
}

/** A run row as the runtime's run: `error` is already CBOR-decoded `SerializedData`. */
function deserializeRunError(run: any): WorkflowRun {
  return run as WorkflowRun;
}

/** A step row as the runtime's step: `error` is already CBOR-decoded `SerializedData`. */
function deserializeStepError(step: any): Step {
  const { startedAt, ...rest } = step;

  return {
    ...rest,
    startedAt,
  } as Step;
}

/**
 * Whether a 23505 came from the correlated-event dedup index.
 *
 * `workflow_events` is partitioned, and Postgres reports the *child* index name
 * on conflict, never the parent's. That generated name is derived from the
 * partition name plus the indexed columns and truncated to 63 bytes, so it is
 * neither the parent name nor a stable suffix — for a short tenant id it ends
 * `_correlation_id_type_idx`, for a longer one the columns are truncated away
 * entirely. Provisioning therefore renames it to `dedupIndexName(tenantId)`, and
 * this matches that exactly. The parent name is still accepted so an
 * unpartitioned table (or a future migration back to one) keeps working.
 */
function isCorrelatedEventUniqueViolation(
  constraint: string | undefined,
  tenantId: string,
): boolean {
  if (!constraint) return false;
  return (
    constraint === "workflow_events_entity_creation_unique" ||
    constraint === dedupIndexName(tenantId)
  );
}

/**
 * Whether a 23505 came from the hook-resume dedup index, under its parent name
 * or the child name provisioning gives it (see
 * {@link isCorrelatedEventUniqueViolation}).
 */
function isHookResumeUniqueViolation(error: unknown, tenantId: string): boolean {
  const pgErr = pgErrorOf(error);
  return (
    pgErr.code === "23505" &&
    (pgErr.constraint === HOOK_RESUME_UNIQUE || pgErr.constraint === resumeDedupIndexName(tenantId))
  );
}

/** A `hook_received` write carrying `resumeHook()`'s idempotency key. */
type HookResumeRequest = {
  correlationId?: string;
  specVersion?: number;
  eventData: { token?: string; payload: unknown } & Record<string, unknown>;
};

/** Hex SHA-256 of a resume payload's bytes, as `resumeHook()` computes it. */
function resumePayloadDigest(payload: unknown): string {
  const bytes = payload instanceof Uint8Array ? payload : cborEncode(payload);
  return createHash("sha256").update(bytes).digest("hex");
}

/**
 * The `hook_received` of a resume that carries a `resumeId`
 * (`capabilities.hookResumeDedup`), ported from upstream world-postgres 5.2.1's
 * `createHookResume`: one event per `(run, resumeId)`, and a retry answered
 * with the event it already committed.
 *
 * One transaction, locking the run and then the hook `FOR UPDATE`, the order
 * the plain `hook_received` takes (see the hook force-claim notes in
 * docs/design.md). The run lock serializes every resume of the run, so a second
 * writer of the same `resumeId` finds the first one's row once it commits.
 *
 * Under the run lock, in this order:
 *
 * 1. A run whose data is gone or going (`expired_at` set, or terminal and
 *    started with `$retention: 0`) answers 410 `INVOCATION_DATA_EXPIRED`, as
 *    upstream's does. Its purge cleared the payload and digest a retry would be
 *    compared with.
 * 2. A committed `hook_received` with this `resumeId` is the answer when its
 *    hook, digest and token match, even after the hook was disposed or the run
 *    finished: the resume was accepted, and its retry must say so. Different
 *    contents under the same id answer 422.
 * 3. Otherwise as the plain write: a terminal run answers `RunExpiredError`; a
 *    hook that is gone, belongs to another run or holds another token answers
 *    `HookNotFoundError`, or `HookForceClaimedError` when it was taken over.
 *
 * The unique index is the backstop for a writer that bypasses the run lock. Its
 * violation retries once, which finds the committed row in step 2.
 */
async function createHookResume(
  drizzle: Drizzle,
  tenantId: string,
  runId: string,
  data: HookResumeRequest,
  params: CreateEventParams & { resumeId: string },
  specVersion: number,
): Promise<EventResult> {
  const hookId = data.correlationId;
  if (!hookId) {
    throw new WorkflowWorldError("Hook identity is required", { status: 400 });
  }
  const digest = resumePayloadDigest(data.eventData.payload);
  if (params.resumePayloadDigest && params.resumePayloadDigest !== digest) {
    throw new WorkflowWorldError("Hook resume digest does not match its payload", {
      status: 422,
    });
  }
  const attempt = () =>
    drizzle.transaction(async (tx) => {
      const [run] = await tx
        .select({
          status: Schema.runs.status,
          attributes: Schema.runs.attributes,
          expiredAt: Schema.runs.expiredAt,
        })
        .from(Schema.runs)
        .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, runId)))
        .for("update")
        .limit(1);
      if (!run) throw new WorkflowRunNotFoundError(runId);
      if (
        run.expiredAt !== null ||
        (isTerminalWorkflowRunStatus(run.status) && purgesUserDataOnFinish(run.attributes))
      ) {
        throw new WorkflowWorldError("Invocation data has expired under the run retention policy", {
          status: 410,
          code: "INVOCATION_DATA_EXPIRED",
        });
      }

      const [prior] = await tx
        .select()
        .from(Schema.events)
        .where(
          and(
            eq(Schema.events.tenantId, tenantId),
            eq(Schema.events.runId, runId),
            eq(Schema.events.resumeId, params.resumeId),
            eq(Schema.events.eventType, "hook_received"),
          ),
        )
        .limit(1);
      if (prior) {
        const parsed = parseStoredEvent(prior);
        const priorToken = (parsed as { eventData?: { token?: unknown } }).eventData?.token;
        if (
          prior.correlationId !== hookId ||
          prior.resumePayloadDigest !== digest ||
          priorToken !== data.eventData.token
        ) {
          throw new WorkflowWorldError("Hook resume identity reused with different contents", {
            status: 422,
          });
        }
        return parsed;
      }

      if (isTerminalWorkflowRunStatus(run.status)) {
        throw new RunExpiredError(
          `Workflow run "${runId}" is already in terminal state "${run.status}"`,
        );
      }
      // Waits on a disposer's DELETE, as the plain `hook_received` does.
      const [hook] = await tx
        .select({ runId: Schema.hooks.runId, token: Schema.hooks.token })
        .from(Schema.hooks)
        .where(and(eq(Schema.hooks.tenantId, tenantId), eq(Schema.hooks.hookId, hookId)))
        .for("update")
        .limit(1);
      if (!hook) {
        const refusal = await forceClaimRefusal(tx, tenantId, runId, hookId, data.eventData);
        if (refusal) throw refusal;
        throw new HookNotFoundError(hookId);
      }
      if (
        hook.runId !== runId ||
        (data.eventData.token !== undefined && hook.token !== data.eventData.token)
      ) {
        throw new HookNotFoundError(hookId);
      }
      const created = await insertEventRow(tx, {
        tenantId,
        runId,
        eventId: allocateEventId(tenantId, runId),
        eventType: "hook_received",
        correlationId: hookId,
        eventData: data.eventData,
        specVersion: data.specVersion ?? specVersion,
        resumeId: params.resumeId,
        resumePayloadDigest: digest,
      });
      if (!created) {
        throw new EntityConflictError(`hook_received for hook "${hookId}" could not be created`);
      }
      // As stored, so a retry answered from the row returns the same event.
      return EventSchema.parse({
        ...data,
        ...created,
        runId,
        specVersion: data.specVersion ?? specVersion,
        resumeId: params.resumeId,
      });
    }, SLOT_INSERT_TRANSACTION);

  let event: Event;
  try {
    event = await attempt();
  } catch (error) {
    if (!isHookResumeUniqueViolation(error, tenantId)) throw error;
    try {
      event = await attempt();
    } catch (retryError) {
      if (!isHookResumeUniqueViolation(retryError, tenantId)) throw retryError;
      throw new EntityConflictError(
        `hook_received with resumeId "${params.resumeId}" is being written concurrently in run "${runId}"; retry`,
      );
    }
  }

  const resolveData = params.resolveData ?? "all";
  const result: EventResult = { event: stripEventDataRefs(event, resolveData) };
  if (typeof params.sinceCursor === "string") {
    const page = await readEventDelta(drizzle, tenantId, runId, params.sinceCursor, resolveData);
    return { ...result, events: page.data, cursor: page.cursor, hasMore: page.hasMore };
  }
  return result;
}

/**
 * The page of a run's events after `cursor` that a create with `sinceCursor`
 * returns: at most 100, with `hasMore` past them.
 */
async function readEventDelta(
  drizzle: Drizzle,
  tenantId: string,
  runId: string,
  cursor: string,
  resolveData: EventsResolveData,
): Promise<PaginatedResponse<Event>> {
  const limit = 100;
  const rows = await drizzle
    .select()
    .from(Schema.events)
    .where(
      and(
        eq(Schema.events.tenantId, tenantId),
        eq(Schema.events.runId, runId),
        gt(Schema.events.eventId, cursor),
      ),
    )
    .orderBy(Schema.events.eventId)
    .limit(limit + 1);
  const data = rows
    .slice(0, limit)
    .map((row) => stripEventDataRefs(parseStoredEvent(row), resolveData));
  return { data, cursor: data.at(-1)?.eventId ?? null, hasMore: rows.length > limit };
}

/**
 * How long a refused restart waits before asking again whether the owner has
 * ended: a tenth of how long the step has run, from 30 s to 5 min. Each ask is a
 * delivery, possibly a cold start, and a step that has run long is likely to
 * run on, so the asks thin out as it does.
 */
function ownerRecheckSeconds(startedAt: Date | null, now: Date): number {
  const runningSeconds = startedAt ? (now.getTime() - startedAt.getTime()) / 1000 : 0;
  return Math.min(300, Math.max(30, Math.ceil(runningSeconds / 10)));
}

function ownerMessageIdOf(eventData: unknown): string | null {
  if (typeof eventData !== "object" || eventData === null) return null;
  const { ownerMessageId } = eventData as { ownerMessageId?: unknown };
  return typeof ownerMessageId === "string" ? ownerMessageId : null;
}

export function createRunsStorage(drizzle: Drizzle, tenantId: string): Storage["runs"] {
  const { runs } = Schema;
  const get = drizzle
    .select()
    .from(runs)
    .where(and(eq(Schema.runs.tenantId, tenantId), eq(runs.runId, sql.placeholder("id"))))
    .limit(1)
    .prepare("workflow_runs_get");

  return {
    get: (async (id, params) => {
      const [value] = await get.execute({ id });
      if (!value) {
        throw new WorkflowRunNotFoundError(id);
      }
      const deserialized = deserializeRunError(compact(value));
      const parsed = WorkflowRunSchema.parse(deserialized);
      const resolveData = params?.resolveData ?? "all";
      return filterRunData(parsed, resolveData);
    }) as Storage["runs"]["get"],
    /**
     * Batched read. Optional in the `Storage` interface, but omitting it is not
     * free: callers fall back to one `get` query per id, and eve reads runs in
     * batches on the replay path.
     *
     * Tenant-scoped like every other read. Duplicate ids collapse into a single
     * query and a miss comes back as `null` in position rather than being dropped,
     * so the caller can still line results up against what it asked for.
     */
    getMany: (async (ids, params) => {
      const uniqueIds = [...new Set(ids)];
      if (uniqueIds.length === 0) {
        return [];
      }

      const values = await drizzle
        .select()
        .from(runs)
        .where(and(eq(Schema.runs.tenantId, tenantId), inArray(runs.runId, uniqueIds)));
      const resolveData = params?.resolveData ?? "all";
      const runsById = new Map(
        values.map((value) => {
          const parsed = WorkflowRunSchema.parse(deserializeRunError(compact(value)));
          return [value.runId, filterRunData(parsed, resolveData)] as const;
        }),
      );

      return ids.map((id) => runsById.get(id) ?? null);
    }) as NonNullable<Storage["runs"]["getMany"]>,
    list: (async (params) => {
      const limit = params?.pagination?.limit ?? 20;
      const fromCursor = params?.pagination?.cursor;

      const all = await drizzle
        .select()
        .from(runs)
        .where(
          and(
            eq(Schema.runs.tenantId, tenantId),
            map(fromCursor, (c) => lt(runs.runId, c)),
            map(params?.workflowName, (wf) => eq(runs.workflowName, wf)),
            // A status array matches any listed status; `[]` matches none,
            // which is what `inArray` renders for an empty list.
            map(params?.status, (status) =>
              Array.isArray(status) ? inArray(runs.status, status) : eq(runs.status, status),
            ),
          ),
        )
        .orderBy(desc(runs.runId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? "all";
      return {
        data: values.map((v) => {
          const deserialized = deserializeRunError(compact(v));
          const parsed = WorkflowRunSchema.parse(deserialized);
          return filterRunData(parsed, resolveData);
        }),
        hasMore,
        cursor: values.at(-1)?.runId ?? null,
      };
    }) as Storage["runs"]["list"],

    experimentalSetAttributes: async (
      runId: string,
      changes: AttributeChange[],
      options?: { allowReservedAttributes?: boolean },
    ): Promise<ExperimentalSetAttributesResult> => {
      // Load existing attributes so the SDK-shape validator can produce
      // a precise error message (cap, duplicate keys, reserved prefix,
      // byte length). The authoritative cap enforcement happens inside
      // the UPDATE statement below — see the `WHERE` clause — so the
      // race between this read and the UPDATE cannot push the row past
      // the per-run cap.
      const [existing] = await drizzle
        .select({ attributes: runs.attributes })
        .from(runs)
        .where(and(eq(Schema.runs.tenantId, tenantId), eq(runs.runId, runId)))
        .limit(1);
      if (!existing) {
        throw new WorkflowRunNotFoundError(runId);
      }

      try {
        validateAttributeChanges(changes, {
          existingKeys: Object.keys(existing.attributes ?? {}),
          allowReservedAttributes: options?.allowReservedAttributes,
        });
      } catch (err) {
        if (err instanceof AttributeValidationError) throw err;
        throw err;
      }

      // Build a single SQL expression that applies all changes
      // atomically. Sets fold into nested `jsonb_set` calls; removes
      // fold into chained `-` (delete) operators.
      let expr = sql`COALESCE(${runs.attributes}, '{}'::jsonb)`;
      for (const { key, value } of changes) {
        if (value === null) {
          expr = sql`${expr} - ${key}`;
        } else {
          expr = sql`jsonb_set(${expr}, ARRAY[${key}]::text[], to_jsonb(${value}::text), true)`;
        }
      }

      // Atomic cap enforcement: only commit the UPDATE if the
      // post-merge key count fits the per-run cap. Computed against
      // the *current* row state, so two concurrent writers adding
      // disjoint keys at the cap boundary cannot both succeed.
      // Drizzle re-renders `expr` twice in the SQL (`SET attributes =
      // ...` + the count check); `jsonb_set` is cheap so the
      // duplication is harmless.
      const [updated] = await drizzle
        .update(runs)
        .set({
          attributes: expr as any,
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(Schema.runs.tenantId, tenantId),
            eq(runs.runId, runId),
            sql`(SELECT COUNT(*) FROM jsonb_object_keys(${expr})) <= ${ATTRIBUTE_MAX_PER_RUN}`,
          ),
        )
        .returning({ attributes: runs.attributes });

      if (!updated) {
        // Either the run vanished mid-call, or the cap-check WHERE
        // clause rejected the UPDATE. Re-read to disambiguate.
        const [stillThere] = await drizzle
          .select({ attributes: runs.attributes })
          .from(runs)
          .where(and(eq(Schema.runs.tenantId, tenantId), eq(runs.runId, runId)))
          .limit(1);
        if (!stillThere) {
          throw new WorkflowRunNotFoundError(runId);
        }
        throw new AttributeValidationError(
          `Run attribute count would exceed limit ${ATTRIBUTE_MAX_PER_RUN} after concurrent write`,
        );
      }

      return { attributes: updated.attributes ?? {} };
    },
  };
}

function map<T, R>(obj: T | null | undefined, fn: (v: T) => R): undefined | R {
  return obj ? fn(obj) : undefined;
}

/**
 * The spec version this World stamps on the runs it creates: always the
 * single-orchestrator version (9), the one eve 1.0 asks for, which this World
 * serves with its in-band writer fence. A `WORKFLOW_SPEC_VERSION` asking for
 * any other version is refused rather than ignored, so a deployment cannot
 * believe it is creating runs of a version it is not.
 */
export function worldSpecVersion(env: Record<string, string | undefined> = process.env): number {
  const requested = env[SPEC_VERSION_ENV_VAR]?.trim();
  if (requested && requested !== String(SPEC_VERSION_SINGLE_ORCHESTRATOR)) {
    throw new Error(
      `${SPEC_VERSION_ENV_VAR}=${requested} is not supported by @evelandhq/workflow-world, which creates only spec ${String(SPEC_VERSION_SINGLE_ORCHESTRATOR)} runs. Unset it or set it to ${String(SPEC_VERSION_SINGLE_ORCHESTRATOR)}.`,
    );
  }
  return SPEC_VERSION_SINGLE_ORCHESTRATOR;
}

/**
 * The events storage, with the in-band writer fence (see the note above
 * `insertEventRow`) around `create` and the fence snapshot on `list`.
 */
export function createEventsStorage(
  drizzle: Drizzle,
  tenantId: string,
  queueNamespace?: string,
  /**
   * The version the World declares to the runtime (`src/index.ts`). It is what
   * the runtime sends on `run_created`, so it is also the only honest fallback
   * when a caller omits `specVersion`.
   */
  specVersion: number = worldSpecVersion(),
  /** The live event feed `subscribe` serves; without one it is absent. */
  feed?: RunEventsFeed,
): Storage["events"] {
  const unfenced = createUnfencedEventsStorage(drizzle, tenantId, queueNamespace, specVersion);
  const fenced: Storage["events"] = {
    ...unfenced,
    async create(
      runId: string | null,
      data: AnyEventRequest,
      params?: CreateEventParams,
    ): Promise<EventResult> {
      // `run_created` opens the count and is never fenced itself.
      if (!params?.inBand || !runId || data.eventType === "run_created") {
        return (unfenced.create as Unfenced["create"])(runId, data, params);
      }
      const expected = params.expectedSeqInBand;
      if (expected === undefined || !Number.isSafeInteger(expected) || expected < 0) {
        throw new WorkflowWorldError(
          `An in-band write to run ${runId} must carry a nonnegative integer expectedSeqInBand`,
          { status: 400 },
        );
      }
      const occurredAt =
        params.occurredAt !== undefined && !Number.isNaN(+new Date(params.occurredAt))
          ? new Date(params.occurredAt)
          : undefined;
      return drizzle.transaction(async (tx) => {
        const [row] = await tx
          .select({ seqInBand: Schema.eventSlots.seqInBand })
          .from(Schema.eventSlots)
          .where(and(eq(Schema.eventSlots.tenantId, tenantId), eq(Schema.eventSlots.runId, runId)))
          .for("update")
          .limit(1);
        // No slots row: a resilient `run_started` whose run this transaction
        // creates (whose advance checks `expected` itself).
        if (row && row.seqInBand !== expected) {
          throw new InBandSupersededError(supersededMessage(runId, expected, row.seqInBand), {
            seqInBand: row.seqInBand,
          });
        }
        const inTransaction = createUnfencedEventsStorage(
          tx as unknown as Drizzle,
          tenantId,
          queueNamespace,
          specVersion,
        );
        return pendingFence.run(
          { tenantId, runId, expected, consumed: false, ...(occurredAt ? { occurredAt } : {}) },
          () => (inTransaction.create as Unfenced["create"])(runId, data, params),
        );
      }, SLOT_INSERT_TRANSACTION);
    },
    async list(params) {
      // Read before listing, in one statement: the count and the highest slot.
      // Every in-band write the count includes committed with its event, so the
      // listing that follows sees it.
      let snapshot = await readEventLogSnapshot(drizzle, tenantId, params.runId);
      let page = await unfenced.list(params);
      if (!snapshot && page.data.some((event) => eventIdToSlot(event.eventId) !== null)) {
        // Creation can commit between these reads: the page then sees the
        // slot-numbered run that the snapshot query missed. Read both again,
        // in the same order, so a newer count is never paired with an older
        // listing that could have missed an in-band event.
        snapshot = await readEventLogSnapshot(drizzle, tenantId, params.runId);
        if (snapshot) page = await unfenced.list(params);
      }
      return snapshot ? { ...page, snapshot } : page;
    },
  };
  // Announces every committed write to the run's live feed (run-events.ts),
  // which reads with the unfenced `list`, as upstream's does.
  return withRunEventFeed(fenced, { drizzle, tenantId, read: unfenced.list, feed });
}

/** The overloads of `create`, collapsed: the fenced wrapper forwards whatever it received. */
type Unfenced = {
  create(
    runId: string | null,
    data: AnyEventRequest,
    params?: CreateEventParams,
  ): Promise<EventResult>;
};

/**
 * The fence snapshot of a run, or `undefined` when it has no
 * `workflow_event_slots` row (the run does not exist).
 */
async function readEventLogSnapshot(
  drizzle: Drizzle,
  tenantId: string,
  runId: string,
): Promise<{ seq: number; seqInBand: number } | undefined> {
  const bodyFrom = sql.raw(String(EVENT_ID_PREFIX.length + 1));
  const [row] = await drizzle
    .select({
      seqInBand: Schema.eventSlots.seqInBand,
      seq: sql<string | null>`(
        select cast(substring(e.id from ${bodyFrom}) as bigint)
          from ${Schema.events} e
         where e.tenant_id = ${tenantId} and e.run_id = ${runId}
           and e.id like ${`${EVENT_ID_PREFIX}%`}
         order by e.id desc
         limit 1
      )`,
    })
    .from(Schema.eventSlots)
    .where(and(eq(Schema.eventSlots.tenantId, tenantId), eq(Schema.eventSlots.runId, runId)))
    .limit(1);
  if (!row) return undefined;
  return { seq: row.seq === null ? 0 : Number(row.seq), seqInBand: row.seqInBand };
}

function createUnfencedEventsStorage(
  drizzle: Drizzle,
  tenantId: string,
  queueNamespace: string | undefined,
  specVersion: number,
): Storage["events"] {
  /**
   * Stamped on the run at creation and never rewritten, because the run rows are
   * the external dispatcher's only record of which topic this deployment's
   * executor registered. `''` is the positive claim "this deployment has no
   * namespace"; NULL is reserved for rows written by code that did not record
   * one at all. Both inserts below use it, and both are `onConflictDoNothing`,
   * so a later process replaying the same run cannot overwrite the provenance of
   * the one that created it.
   */
  const runQueueNamespace = queueNamespace ?? "";
  const hookRetentionLimitMs = getHookRetentionLimitMs();
  const ownerRunIsTerminal = drizzle
    .select({ runId: Schema.runs.runId })
    .from(Schema.runs)
    .where(
      and(
        eq(Schema.runs.tenantId, tenantId),
        eq(Schema.runs.runId, Schema.hooks.runId),
        inArray(Schema.runs.status, TERMINAL_WORKFLOW_RUN_STATUSES),
      ),
    );
  /**
   * A hook is only collectable once its retention has lapsed. NULL means the
   * caller never asked for any, which is the overwhelming majority.
   */
  const hookRetentionEnded = or(
    isNull(Schema.hooks.tokenRetentionUntil),
    lte(Schema.hooks.tokenRetentionUntil, sql`now()`),
  );
  const ulid = monotonicFactory();
  const { events } = Schema;

  // Prepared statements for validation queries (performance optimization)
  const getRunForValidation = drizzle
    .select({
      status: Schema.runs.status,
      specVersion: Schema.runs.specVersion,
    })
    .from(Schema.runs)
    .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, sql.placeholder("runId"))))
    .limit(1)
    .prepare("events_get_run_for_validation");

  const getAncestorRetention = drizzle
    .select({
      retentionClass: Schema.runs.retentionClass,
      retentionRootRunId: Schema.runs.retentionRootRunId,
    })
    .from(Schema.runs)
    .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, sql.placeholder("runId"))))
    .limit(1)
    .prepare("events_get_ancestor_retention");

  const resolveCreationRetention = (
    runId: string,
    retentionClass: string | undefined,
    attributes: Record<string, string> | undefined,
  ) =>
    resolveRunRetentionForCreation({
      runId,
      retentionClass,
      attributes,
      getAncestorRetention: async (ancestorRunId) =>
        (await getAncestorRetention.execute({ runId: ancestorRunId }))[0],
    });

  const getStepForValidation = drizzle
    .select({
      status: Schema.steps.status,
      startedAt: Schema.steps.startedAt,
      retryAfter: Schema.steps.retryAfter,
      ownerMessageId: Schema.steps.ownerMessageId,
    })
    .from(Schema.steps)
    .where(
      and(
        eq(Schema.steps.tenantId, tenantId),
        eq(Schema.steps.runId, sql.placeholder("runId")),
        eq(Schema.steps.stepId, sql.placeholder("stepId")),
      ),
    )
    .limit(1)
    .prepare("events_get_step_for_validation");

  const getHookByToken = drizzle
    .select({ hookId: Schema.hooks.hookId, runId: Schema.hooks.runId })
    .from(Schema.hooks)
    .where(
      and(
        eq(Schema.hooks.tenantId, tenantId),
        hookTokenEquals(sql.placeholder("token")),
        or(gt(Schema.hooks.tokenRetentionUntil, sql`now()`), notExists(ownerRunIsTerminal)),
      ),
    )
    .limit(1)
    .prepare("events_get_hook_by_token");

  // Used to distinguish a real same-hook duplicate from an orphaned
  // hook row left behind by a process / database interruption between
  // the hook INSERT and the events INSERT below (see the recovery
  // logic in the hook_created branch).
  const getHookCreatedEvent = drizzle
    .select({ eventId: events.eventId })
    .from(events)
    .where(
      and(
        eq(Schema.events.tenantId, tenantId),
        eq(events.runId, sql.placeholder("runId")),
        eq(events.correlationId, sql.placeholder("correlationId")),
        eq(events.eventType, sql.placeholder("eventType")),
      ),
    )
    .limit(1)
    .prepare("events_get_hook_created_for_run_correlation");

  const getWaitForValidation = drizzle
    .select({
      status: Schema.waits.status,
    })
    .from(Schema.waits)
    .where(
      and(eq(Schema.waits.tenantId, tenantId), eq(Schema.waits.waitId, sql.placeholder("waitId"))),
    )
    .limit(1)
    .prepare("events_get_wait_for_validation");

  return {
    async create(
      runId: string | null,
      data: AnyEventRequest,
      params?: CreateEventParams,
    ): Promise<EventResult> {
      // Refuse rather than silently clamp: a caller that asked for 90 days and
      // was given 30 would believe its token was reserved for three months.
      if (
        data.eventType === "hook_created" &&
        (data as { eventData?: { tokenRetentionUntil?: Date } }).eventData?.tokenRetentionUntil !==
          undefined
      ) {
        const requested = new Date(
          (data as { eventData: { tokenRetentionUntil: Date } }).eventData.tokenRetentionUntil,
        ).getTime();
        if (requested > Date.now() + hookRetentionLimitMs) {
          throw new WorkflowWorldError(
            `Hook minimum retention cannot exceed ${String(hookRetentionLimitMs / DAY_MS)} days in the Postgres World.`,
            { status: 400 },
          );
        }
      }

      // The start Hook (`start({ experimental_hook })`), on either creating
      // write: the direct `run_created`, or the queued copy's resilient
      // `run_started`. Checked before anything is written; a refusal is
      // permanent, so it carries the code that stops the queued copy retrying.
      const startHook: StartHook | undefined =
        data.eventType === "run_created" || data.eventType === "run_started"
          ? ((data as { eventData?: { startHook?: StartHook } }).eventData?.startHook ?? undefined)
          : undefined;
      if (startHook) assertStartHookAdmissible(startHook, hookRetentionLimitMs);

      // A slot-numbered id is chosen by the INSERT that commits it, so callers
      // take this immediately before writing.
      let eventId: string | undefined;
      // Set only by run_created, whose event commits together with its run row.
      let runCreatedAt: Date | undefined;
      const getEventId = (): string | SQL<string> =>
        eventId ?? allocateEventId(tenantId, effectiveRunId);

      // For run_created events, use client-provided runId or generate one server-side
      let effectiveRunId: string;
      if (data.eventType === "run_created" && (!runId || runId === "")) {
        effectiveRunId = `wrun_${ulid()}`;
      } else if (!runId) {
        throw new Error("runId is required for non-run_created events");
      } else {
        effectiveRunId = runId;
      }

      // Validate client-provided runId timestamp is within acceptable threshold
      if (data.eventType === "run_created" && runId && runId !== "") {
        const validationError = validateUlidTimestamp(effectiveRunId, "wrun_");
        if (validationError) {
          // A start Hook candidate this old can never be created (the orphan
          // bound is the same threshold), so its refusal is permanent for both
          // of its copies.
          throw new WorkflowWorldError(
            validationError,
            startHook
              ? { status: 400, code: START_HOOK_ADMISSION_REJECTED, reason: "expired" }
              : undefined,
          );
        }
      }

      // The runtime always sends specVersion (it is the World's own declaration);
      // the fallback exists so an out-of-band caller lands on the same version.
      const effectiveSpecVersion = data.specVersion ?? specVersion;

      // Track entity created/updated for EventResult
      let run: WorkflowRun | undefined;
      let step: Step | undefined;
      let hook: Hook | undefined;
      let wait: Wait | undefined;
      // Lazy step start: set true when this step_started atomically created
      // the step (the caller won the create-claim). Surfaced on EventResult
      // as the runtime's exactly-once ownership signal.
      let stepCreatedLazily = false;
      const now = new Date();

      // Terminal step statuses for use in SQL WHERE clauses (atomic guard).
      // Must match the Vercel world's conditional expressions:
      //   ne(status, 'completed') AND ne(status, 'failed') AND ne(status, 'cancelled')
      const terminalStepStatuses: (typeof Schema.steps.status.enumValues)[number][] = [
        ...TERMINAL_STEP_STATUSES,
      ];

      // ============================================================
      // VALIDATION: Terminal state and event ordering checks
      // ============================================================

      // Get current run state for validation (if not creating a new run)
      // Skip run validation for step_completed and step_retrying - they only operate
      // on running steps, and running steps are always allowed to modify regardless
      // of run state. This optimization saves database queries per step event.
      let currentRun: { status: string; specVersion: number | null } | null = null;
      const skipRunValidationEvents = ["step_completed", "step_retrying"];
      if (data.eventType !== "run_created" && !skipRunValidationEvents.includes(data.eventType)) {
        // Use prepared statement for better performance
        const [runValue] = await getRunForValidation.execute({
          runId: effectiveRunId,
        });
        currentRun = runValue ?? null;

        // Resilient start: run_started on non-existent run with eventData
        // creates the run first, so the queue can bootstrap a run that
        // failed to create during start().
        if (
          data.eventType === "run_started" &&
          !currentRun &&
          "eventData" in data &&
          data.eventData
        ) {
          const runInputData = (data as any).eventData as {
            deploymentId?: string;
            workflowName?: string;
            input?: any;
            executionContext?: Record<string, any>;
            attributes?: Record<string, string>;
            allowReservedAttributes?: true;
            encryptionPublicKey?: string;
            retentionClass?: string;
          };
          if (
            runInputData.deploymentId &&
            runInputData.workflowName &&
            runInputData.input !== undefined
          ) {
            validateAttributeChanges(
              Object.entries(runInputData.attributes ?? {}).map(([key, value]) => ({ key, value })),
              {
                allowReservedAttributes: runInputData.allowReservedAttributes === true,
              },
            );
            const { retentionClass, retentionRootRunId } = await resolveCreationRetention(
              effectiveRunId,
              runInputData.retentionClass,
              runInputData.attributes,
            );
            // Create run + run_created event atomically. The
            // transaction ensures we never have an orphaned run
            // without its run_created event.
            //
            // The queued copy of an atomic start admits its candidate here when
            // it beats the direct `run_created`; both reach the one decision
            // recorded for the candidate.
            let startHookDecision: StartHookDecision | undefined;
            const inserted = await insertRunWithCreatedEvent(
              drizzle,
              {
                tenantId,
                runId: effectiveRunId,
                deploymentId: runInputData.deploymentId,
                workflowName: runInputData.workflowName,
                specVersion: effectiveSpecVersion,
                input: runInputData.input as SerializedContent,
                // Upstream casts this to SerializedContent (an array type)
                // even though both the source and the column are keyed
                // objects. The cast is a no-op at runtime and wrong at the
                // type level, so the value is passed through unchanged.
                executionContext: runInputData.executionContext,
                attributes: runInputData.attributes,
                encryptionPublicKey: runInputData.encryptionPublicKey,
                status: "pending",
                queueNamespace: runQueueNamespace,
                retentionClass,
                retentionRootRunId,
                startHook: startHook && runStartHook(effectiveRunId, startHook),
              },
              {
                eventData: {
                  deploymentId: runInputData.deploymentId,
                  workflowName: runInputData.workflowName,
                  input: runInputData.input,
                  executionContext: runInputData.executionContext,
                  attributes: runInputData.attributes,
                  allowReservedAttributes: runInputData.allowReservedAttributes,
                  encryptionPublicKey: runInputData.encryptionPublicKey,
                  retentionClass: runInputData.retentionClass,
                  ...(startHook ? { startHook: admittedStartHook(effectiveRunId, startHook) } : {}),
                },
                specVersion: effectiveSpecVersion,
              },
              startHook &&
                (async (tx) => {
                  startHookDecision = await decideStartHookAdmission(
                    tx,
                    tenantId,
                    effectiveRunId,
                    startHook,
                    effectiveSpecVersion,
                  );
                  return startHookDecision.decision === "accepted" && !startHookDecision.replayed;
                }),
            );
            // Thrown only now: the refusal had to commit to be immutable.
            const decided = startHookDecision as StartHookDecision | undefined;
            if (startHook && decided?.decision === "rejected") {
              throw startHookConflict(startHook, decided.conflictingRunId);
            }
            const createdRun = inserted;

            if (createdRun) {
              currentRun = {
                status: "pending",
                specVersion: effectiveSpecVersion,
              };
            } else {
              // Run already exists (concurrent run_created won the
              // race). Re-read so downstream logic sees the real state.
              const [runValue] = await getRunForValidation.execute({
                runId: effectiveRunId,
              });
              currentRun = runValue ?? null;
            }
          }
        }
      }

      // ============================================================
      // VERSION COMPATIBILITY: Check run spec version
      // ============================================================
      // For events that have fetched the run, check version compatibility.
      // Skip for run_created (no existing run) and runtime events (step_completed, step_retrying).
      if (currentRun) {
        // Check if run requires a newer world version. The ceiling is what this
        // World can READ, which may sit above what it declares and stamps.
        if (requiresNewerWorld(currentRun.specVersion)) {
          throw new RunNotSupportedError(currentRun.specVersion!, SPEC_VERSION_MAX_SUPPORTED);
        }
      }
      if (data.eventType === "attr_set" && !currentRun) {
        throw new WorkflowRunNotFoundError(effectiveRunId);
      }

      // A resume carrying `resumeHook()`'s idempotency key. Ahead of the
      // terminal-run guard and the hook existence check, as upstream's: a
      // committed resume stays accepted after its hook was disposed or its run
      // finished, so its retry is answered with the event.
      if (data.eventType === "hook_received" && params?.resumeId) {
        return createHookResume(
          drizzle,
          tenantId,
          effectiveRunId,
          data as HookResumeRequest,
          { ...params, resumeId: params.resumeId },
          effectiveSpecVersion,
        );
      }

      // Lazy step start: a step_started carrying step-creation data
      // (stepName + input) may arrive with no prior step_created — it creates
      // the step on the fly (see the materialization block below). This
      // mirrors the resilient run_started path. Detect it here so the
      // entity-creation terminal-run guard treats it like a creation and the
      // "step must exist" ordering guard below doesn't reject it.
      const createsChildEntity = isChildEntityCreationEvent(data);
      const lazyStepStart = createsChildEntity && data.eventType === "step_started";
      // On a single-orchestrator run (spec 9) an inline step's creation IS its
      // first `step_started`: the runtime reads the step's name and input off
      // it and counts it as one position. So the lazy start keeps its input and
      // writes no synthetic `step_created`, which would take a second position
      // the orchestrator never accounted for. Spec 8 runs keep both.
      const startCreatesStep =
        lazyStepStart &&
        (currentRun?.specVersion ?? effectiveSpecVersion) >= SPEC_VERSION_SINGLE_ORCHESTRATOR;

      // Run terminal state validation
      if (currentRun && isTerminalWorkflowRunStatus(currentRun.status)) {
        // Idempotent operation: run_cancelled on already cancelled run is allowed
        if (data.eventType === "run_cancelled" && currentRun.status === "cancelled") {
          // Get full run for return value
          const [fullRun] = await drizzle
            .select()
            .from(Schema.runs)
            .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
            .limit(1);

          // Create the event (still record it)
          const value = await insertEventRow(drizzle, {
            tenantId,
            runId: effectiveRunId,
            eventId: getEventId(),
            correlationId: data.correlationId,
            eventType: data.eventType,
            eventData: "eventData" in data ? data.eventData : undefined,
            specVersion: effectiveSpecVersion,
          });
          if (!value) {
            throw new EntityConflictError(
              `run_cancelled for run "${effectiveRunId}" could not be created`,
            );
          }

          const result = {
            ...data,
            ...value,
            runId: effectiveRunId,
          };
          const parsed = EventSchema.parse(result);
          const resolveData = params?.resolveData ?? "all";
          const lifecycleRun = fullRun ? deserializeRunError(compact(fullRun)) : undefined;
          return {
            event: stripEventDataRefs(parsed, resolveData),
            run: lifecycleRun,
            ...(lifecycleRun ? { maxEvents: getMaxEventsPerRun() } : {}),
          };
        }

        // For run_started on terminal runs, use RunExpiredError so the
        // runtime knows to exit without retrying.
        if (data.eventType === "run_started") {
          throw new RunExpiredError(
            `Workflow run "${effectiveRunId}" is already in terminal state "${currentRun.status}"`,
          );
        }

        // Other run state transitions are not allowed on terminal runs
        if (isTerminalRunEventType(data.eventType)) {
          throw new EntityConflictError(
            `Cannot transition run from terminal state "${currentRun.status}"`,
          );
        }

        // Creating new entities on terminal runs is not allowed. A lazy
        // step_started creates a step, so it is rejected here too — a bare
        // (non-lazy) step_started falls through to the step-validation block
        // below, which uses RunExpiredError for terminal runs.
        if (createsChildEntity) {
          throw new EntityConflictError(
            `Cannot create new entities on run in terminal state "${currentRun.status}"`,
          );
        }

        if (data.eventType === "attr_set") {
          throw new EntityConflictError(
            `Cannot set attributes on run in terminal state "${currentRun.status}"`,
          );
        }
      }

      // Step-related event validation (ordering and terminal state)
      // Fetch status + startedAt so we can reuse for step_started (avoid double read)
      // Skip validation for step_completed/step_failed - use conditional UPDATE instead
      let validatedStep: {
        status: string;
        startedAt: Date | null;
        retryAfter: Date | null;
        ownerMessageId: string | null;
      } | null = null;
      const stepEventsNeedingValidation = ["step_started", "step_retrying"];
      if (stepEventsNeedingValidation.includes(data.eventType) && data.correlationId) {
        // Use prepared statement for better performance
        const [existingStep] = await getStepForValidation.execute({
          runId: effectiveRunId,
          stepId: data.correlationId,
        });

        validatedStep = existingStep ?? null;

        // Event ordering: step must exist before these events — except on the
        // lazy-start path, where step_started creates the step itself.
        if (!validatedStep && !lazyStepStart) {
          throw new WorkflowWorldError(`Step "${data.correlationId}" not found`);
        }

        // Lazy start exactly-once gate: a lazy step_started always CREATES the
        // step (the owned-inline path only sends one for a step whose
        // step_created it deferred). If the step already exists, a concurrent
        // handler won the create — this caller is a loser and must not start or
        // run the step. Throw EntityConflictError so the runtime's executeStep
        // maps it to `skipped`. Critical: the start UPDATE below permits
        // re-starting a non-terminal step (retries rely on that), so without
        // this gate a loser would re-start a running step and run the body a
        // second time. (A concurrent create that lands after this read is also
        // caught by the onConflictDoNothing()+returning() claim below.)
        if (lazyStepStart && validatedStep) {
          throw new EntityConflictError(`Step "${data.correlationId}" already created`);
        }

        // Terminal-state checks only apply when the step already exists.
        // validatedStep is null only on the lazy-start path (no step yet),
        // where there is nothing terminal to guard against.
        if (validatedStep) {
          // Step terminal state validation
          if (isTerminalStepStatus(validatedStep.status)) {
            throw new EntityConflictError(
              `Cannot modify step in terminal state "${validatedStep.status}"`,
            );
          }

          // On terminal runs: only allow completing/failing in-progress steps
          if (currentRun && isTerminalWorkflowRunStatus(currentRun.status)) {
            if (validatedStep.status !== "running") {
              throw new RunExpiredError(
                `Cannot modify non-running step on run in terminal state "${currentRun.status}"`,
              );
            }
          }
        }
      }

      // Hook-related event validation (existence).
      //
      // An unlocked read outside any transaction, so it settles only the case
      // where the hook was already gone when the request arrived. It is NOT what
      // orders a delivery against a disposal -- own or forced -- since that can
      // commit between this read and the append. Both writers take the hook
      // row's lock for that; see the `hook_disposed` and `hook_received`
      // branches below.
      if (isHookEventRequiringExistence(data.eventType) && data.correlationId) {
        const [existingHook] = await drizzle
          .select({ hookId: Schema.hooks.hookId })
          .from(Schema.hooks)
          .where(
            and(eq(Schema.hooks.tenantId, tenantId), eq(Schema.hooks.hookId, data.correlationId)),
          )
          .limit(1);

        if (!existingHook) {
          // A delivery that resolved a hook before another run force-claimed its
          // token is a redirect, not a drop, whether it arrives after the
          // takeover committed (here) or races it (the locked re-check in the
          // `hook_received` branch).
          if (data.eventType === "hook_received") {
            const refusal = await forceClaimRefusal(
              drizzle,
              tenantId,
              effectiveRunId,
              data.correlationId,
              (data as { eventData?: unknown }).eventData,
            );
            if (refusal) throw refusal;
          }
          throw new HookNotFoundError(data.correlationId);
        }
      }

      // A single-orchestrator run's waits are completed only by its
      // orchestrator, which runs ahead of far-off waits on that assumption: an
      // out-of-band completion could land below its speculative writes. A
      // caller wakes the run instead, and the orchestrator completes the wait.
      // Upstream's rule (world-local 5.6.2), before anything is written.
      if (
        data.eventType === "wait_completed" &&
        params?.inBand !== true &&
        (currentRun?.specVersion ?? 0) >= SPEC_VERSION_SINGLE_ORCHESTRATOR
      ) {
        throw new WorkflowWorldError(
          "On a single-orchestrator run, wait_completed is written only by the run's orchestrator. Wake the run instead; its orchestrator completes the wait.",
          { status: 409, code: "wait-completion-in-band-only" },
        );
      }

      // ============================================================
      // Entity creation/updates based on event type
      // ============================================================

      // Handle run_created event: create the run entity atomically
      if (data.eventType === "run_created") {
        const eventData = (data as any).eventData as {
          deploymentId: string;
          workflowName: string;
          input: any[];
          executionContext?: Record<string, any>;
          attributes?: Record<string, string>;
          allowReservedAttributes?: true;
          encryptionPublicKey?: string;
          retentionClass?: string;
        };
        validateAttributeChanges(
          Object.entries(eventData.attributes ?? {}).map(([key, value]) => ({
            key,
            value,
          })),
          {
            allowReservedAttributes: eventData.allowReservedAttributes === true,
          },
        );
        const { retentionClass, retentionRootRunId } = await resolveCreationRetention(
          effectiveRunId,
          eventData.retentionClass,
          eventData.attributes,
        );
        // Atomic start: decide the candidate in the transaction that creates
        // its run, so the start Hook and the run commit together.
        let startHookDecision: StartHookDecision | undefined;
        const createdRun = await insertRunWithCreatedEvent(
          drizzle,
          {
            tenantId,
            runId: effectiveRunId,
            deploymentId: eventData.deploymentId,
            workflowName: eventData.workflowName,
            // Propagate specVersion from the event to the run entity
            specVersion: effectiveSpecVersion,
            input: eventData.input as SerializedContent,
            // See the note on the resilient-start insert above: upstream's cast
            // to an array type is wrong for a keyed object column.
            executionContext: eventData.executionContext,
            attributes: eventData.attributes,
            encryptionPublicKey: eventData.encryptionPublicKey,
            status: "pending",
            queueNamespace: runQueueNamespace,
            retentionClass,
            retentionRootRunId,
            startHook: startHook && runStartHook(effectiveRunId, startHook),
          },
          {
            // The stored `run_created` names the start Hook's id: the runtime
            // binds the workflow's `createHook({ token })` to it on every replay.
            eventData: startHook
              ? { ...eventData, startHook: admittedStartHook(effectiveRunId, startHook) }
              : eventData,
            specVersion: effectiveSpecVersion,
          },
          startHook &&
            (async (tx) => {
              startHookDecision = await decideStartHookAdmission(
                tx,
                tenantId,
                effectiveRunId,
                startHook,
                effectiveSpecVersion,
              );
              return startHookDecision.decision === "accepted" && !startHookDecision.replayed;
            }),
        );
        const decided = startHookDecision as StartHookDecision | undefined;
        if (startHook && decided?.decision === "rejected") {
          // Only a refused candidate creates nothing, and the refusal had to
          // commit before it could be answered.
          throw startHookConflict(startHook, decided.conflictingRunId);
        }
        if (!createdRun && startHook && decided && decided.decision !== "rejected") {
          // Accepted earlier (by this call's retry or the queued copy): answer
          // with that run rather than EntityConflictError. A run created
          // without a start Hook is answered the same way: its `startHook` is
          // absent, which `start()` reports as a start that was not idempotent
          // rather than a refusal.
          const [existingRun] = await drizzle
            .select()
            .from(Schema.runs)
            .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
            .limit(1);
          const [existingEvent] = await drizzle
            .select({ eventId: Schema.events.eventId, createdAt: Schema.events.createdAt })
            .from(Schema.events)
            .where(
              and(
                eq(Schema.events.tenantId, tenantId),
                eq(Schema.events.runId, effectiveRunId),
                eq(Schema.events.eventType, "run_created"),
              ),
            )
            .limit(1);
          if (!existingRun || !existingEvent) {
            // The run was admitted and has since been deleted.
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          eventId = existingEvent.eventId;
          runCreatedAt = existingEvent.createdAt;
          run = deserializeRunError(compact(existingRun));
        } else // No row back means the run already exists — typically because the
        // resilient start path (a `run_started` for a run that did not exist yet)
        // won a TOCTOU race and created it.
        //
        // Surfacing the conflict matters twice over. eve's `start()` asserts
        // `result.run` and already treats `EntityConflictError` as benign, so
        // returning `{ run: undefined }` handed it a value it cannot use and no
        // typed error to branch on. And falling through reached the generic event
        // INSERT below, which appended a SECOND `run_created` to the log —
        // `run_created` is outside the dedup partial index (its predicate covers
        // only step/hook/wait/attr events), so nothing stopped it, and replay
        // would then see two.
        if (!createdRun) {
          throw new EntityConflictError(`Workflow run "${effectiveRunId}" already exists`);
        } else {
          // The event is already in the log: it committed with the run row, so
          // the generic event INSERT below is skipped.
          eventId = createdRun.eventId;
          runCreatedAt = createdRun.createdAt;
          run = deserializeRunError(compact(createdRun.run));
        }
      }

      // Handle run_started event: update run status
      if (data.eventType === "run_started") {
        // If the run is already running, return it without inserting a
        // duplicate run_started event.  This makes run_started idempotent
        // for concurrent invocations: replay is deterministic, so letting
        // multiple callers proceed with the same run is safe.  We skip
        // preloaded events here because this is a rare race-condition path
        // — the runtime falls back to loadWorkflowRunEvents().
        if (currentRun?.status === "running") {
          const [fullRun] = await drizzle
            .select()
            .from(Schema.runs)
            .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
            .limit(1);
          if (fullRun) {
            return {
              run: deserializeRunError(compact(fullRun)),
              maxEvents: getMaxEventsPerRun(),
            };
          }
        }

        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: "running",
            startedAt: now,
            updatedAt: now,
          })
          .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        }
      }

      // Terminal run statuses for use in SQL WHERE clauses (atomic guard).
      // Must match the Vercel world's conditional expressions:
      //   ne(status, 'completed') AND ne(status, 'failed') AND ne(status, 'cancelled')
      const terminalRunStatuses: (typeof Schema.runs.status.enumValues)[number][] = [
        ...TERMINAL_WORKFLOW_RUN_STATUSES,
      ];

      // Handle run_completed event: update run status and cleanup hooks
      // Uses conditional UPDATE to prevent completing an already-terminal run.
      if (data.eventType === "run_completed") {
        const eventData = (data as any).eventData as { output?: any };
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: "completed",
            output: eventData.output as SerializedContent | undefined,
            completedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq(Schema.runs.tenantId, tenantId),
              eq(Schema.runs.runId, effectiveRunId),
              notInArray(Schema.runs.status, terminalRunStatuses),
            ),
          )
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        } else {
          const [existing] = await getRunForValidation.execute({
            runId: effectiveRunId,
          });
          if (!existing) {
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          if (isTerminalWorkflowRunStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot transition run from terminal state "${existing.status}"`,
            );
          }
        }
        // Delete all hooks and waits for this run to allow token reuse
        await Promise.all([
          drizzle.delete(Schema.hooks).where(
            and(
              eq(Schema.hooks.tenantId, tenantId),
              eq(Schema.hooks.runId, effectiveRunId),
              // A retained token outlives its run on purpose: that is the whole
              // point of `tokenRetentionUntil`, and deleting the row here would
              // free the token for immediate reuse.
              hookRetentionEnded,
            ),
          ),
          drizzle
            .delete(Schema.waits)
            .where(
              and(eq(Schema.waits.tenantId, tenantId), eq(Schema.waits.runId, effectiveRunId)),
            ),
        ]);
      }

      // Handle run_failed event: update run status and cleanup hooks
      // Uses conditional UPDATE to prevent failing an already-terminal run.
      if (data.eventType === "run_failed") {
        const eventData = (data as any).eventData as {
          error: unknown;
          errorCode?: string;
        };
        // The error field is SerializedData (Uint8Array) produced by
        // dehydrateRunError. We store it verbatim in the error_cbor column;
        // consumers hydrate via hydrateRunError.
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: "failed",
            error: eventData.error as SerializedData,
            errorCode: eventData.errorCode,
            completedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq(Schema.runs.tenantId, tenantId),
              eq(Schema.runs.runId, effectiveRunId),
              notInArray(Schema.runs.status, terminalRunStatuses),
            ),
          )
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        } else {
          const [existing] = await getRunForValidation.execute({
            runId: effectiveRunId,
          });
          if (!existing) {
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          if (isTerminalWorkflowRunStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot transition run from terminal state "${existing.status}"`,
            );
          }
        }
        // Delete all hooks and waits for this run to allow token reuse
        await Promise.all([
          drizzle.delete(Schema.hooks).where(
            and(
              eq(Schema.hooks.tenantId, tenantId),
              eq(Schema.hooks.runId, effectiveRunId),
              // A retained token outlives its run on purpose: that is the whole
              // point of `tokenRetentionUntil`, and deleting the row here would
              // free the token for immediate reuse.
              hookRetentionEnded,
            ),
          ),
          drizzle
            .delete(Schema.waits)
            .where(
              and(eq(Schema.waits.tenantId, tenantId), eq(Schema.waits.runId, effectiveRunId)),
            ),
        ]);
      }

      // Handle run_cancelled event: update run status and cleanup hooks
      // Uses conditional UPDATE to prevent cancelling an already-terminal run.
      // Note: idempotent run_cancelled on already-cancelled runs is handled
      // earlier in the pre-validation block (creates event and returns early).
      if (data.eventType === "run_cancelled") {
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: "cancelled",
            completedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq(Schema.runs.tenantId, tenantId),
              eq(Schema.runs.runId, effectiveRunId),
              notInArray(Schema.runs.status, terminalRunStatuses),
            ),
          )
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        } else {
          const [existing] = await getRunForValidation.execute({
            runId: effectiveRunId,
          });
          if (!existing) {
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          if (isTerminalWorkflowRunStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot transition run from terminal state "${existing.status}"`,
            );
          }
        }
        // Delete all hooks and waits for this run to allow token reuse
        await Promise.all([
          drizzle.delete(Schema.hooks).where(
            and(
              eq(Schema.hooks.tenantId, tenantId),
              eq(Schema.hooks.runId, effectiveRunId),
              // A retained token outlives its run on purpose: that is the whole
              // point of `tokenRetentionUntil`, and deleting the row here would
              // free the token for immediate reuse.
              hookRetentionEnded,
            ),
          ),
          drizzle
            .delete(Schema.waits)
            .where(
              and(eq(Schema.waits.tenantId, tenantId), eq(Schema.waits.runId, effectiveRunId)),
            ),
        ]);
      }

      if (data.eventType === "attr_set") {
        const { changes, allowReservedAttributes } = data.eventData;
        // Dedup pre-check for correlated workflow writes: if the event is
        // already in the log (a redelivered/replayed duplicate), reject
        // BEFORE materializing onto the run. Without this, a duplicate —
        // including a pathological one carrying different changes for the
        // same correlationId — would mutate `run.attributes` and then fail
        // the event insert, leaving the snapshot out of sync with the
        // event log. The unique index on the insert below still guards the
        // truly-concurrent race; both writers of that race carry identical
        // changes (deterministic replay), so the double-applied update is
        // idempotent there.
        if (data.correlationId && data.eventData.writer.type === "workflow") {
          const [duplicate] = await drizzle
            .select({ eventId: events.eventId })
            .from(events)
            .where(
              and(
                eq(Schema.events.tenantId, tenantId),
                eq(events.runId, effectiveRunId),
                eq(events.correlationId, data.correlationId),
                eq(events.eventType, "attr_set"),
              ),
            )
            .limit(1);
          if (duplicate) {
            throw new EntityConflictError(
              `attr_set for correlationId "${data.correlationId}" already exists in run "${effectiveRunId}"`,
            );
          }
        }
        const [existing] = await drizzle
          .select({ attributes: Schema.runs.attributes })
          .from(Schema.runs)
          .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
          .limit(1);
        if (!existing) {
          throw new WorkflowRunNotFoundError(effectiveRunId);
        }
        validateAttributeChanges(changes, {
          existingKeys: Object.keys(existing.attributes ?? {}),
          allowReservedAttributes: allowReservedAttributes === true,
        });

        let expr = sql`COALESCE(${Schema.runs.attributes}, '{}'::jsonb)`;
        for (const { key, value } of changes) {
          if (value === null) {
            expr = sql`${expr} - ${key}`;
          } else {
            expr = sql`jsonb_set(${expr}, ARRAY[${key}]::text[], to_jsonb(${value}::text), true)`;
          }
        }

        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            attributes: expr as any,
            updatedAt: now,
          })
          .where(
            and(
              eq(Schema.runs.tenantId, tenantId),
              eq(Schema.runs.runId, effectiveRunId),
              sql`(SELECT COUNT(*) FROM jsonb_object_keys(${expr})) <= ${ATTRIBUTE_MAX_PER_RUN}`,
            ),
          )
          .returning();
        if (!runValue) {
          // The guarded update matches zero rows either because the cap
          // condition failed or because the run row disappeared between the
          // existence check above and this update — distinguish the two so
          // the error is not misattributed.
          const [stillExists] = await drizzle
            .select({ runId: Schema.runs.runId })
            .from(Schema.runs)
            .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
            .limit(1);
          if (!stillExists) {
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          throw new AttributeValidationError(
            `Run attribute count would exceed limit ${ATTRIBUTE_MAX_PER_RUN}`,
          );
        }
        run = deserializeRunError(compact(runValue));
      }

      // Strip eventData from run_started — it belongs on run_created only.
      // For step_started on the lazy-start path, strip only the step `input`
      // (it belongs on the synthetic step_created written below); `stepName`
      // is preserved for the client replay consumer's step-name divergence
      // check.
      let storedEventData: unknown;
      if (data.eventType === "run_started") {
        storedEventData = undefined;
      } else if ("eventData" in data && data.eventData) {
        if (
          data.eventType === "step_started" &&
          !startCreatesStep &&
          "input" in (data.eventData as Record<string, unknown>)
        ) {
          const { input: _strippedInput, ...rest } = data.eventData as {
            input?: unknown;
          } & Record<string, unknown>;
          storedEventData = rest;
        } else if (data.eventType === "run_created" && startHook) {
          storedEventData = {
            ...(data.eventData as Record<string, unknown>),
            startHook: admittedStartHook(effectiveRunId, startHook),
          };
        } else {
          storedEventData = data.eventData;
        }
      } else {
        storedEventData = undefined;
      }

      // Handle step_created event: create step entity
      if (data.eventType === "step_created") {
        const eventData = (data as any).eventData as {
          stepName: string;
          input: any;
        };
        const [stepValue] = await drizzle
          .insert(Schema.steps)
          .values({
            tenantId,
            runId: effectiveRunId,
            stepId: data.correlationId!,
            stepName: eventData.stepName,
            input: eventData.input as SerializedContent,
            status: "pending",
            attempt: 0,
            // Propagate specVersion from the event to the step entity
            specVersion: effectiveSpecVersion,
          })
          .onConflictDoNothing()
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        }
      }

      let value: { createdAt: Date } | undefined = runCreatedAt
        ? { createdAt: runCreatedAt }
        : undefined;

      // Handle step_started event: increment attempt and set the step to
      // running, then write the matching event log entry in the same
      // transaction. The guarded UPDATE takes the step row lock; keeping the
      // event INSERT behind that lock prevents a late step_started from being
      // ordered after a concurrent terminal event that already won the row.
      if (data.eventType === "step_started") {
        value = await drizzle.transaction(async (tx) => {
          // Lazy step start: no prior step_created exists, but this
          // step_started carries the step-creation data. The step INSERT is
          // the ownership claim: only the caller that inserts the row gets to
          // run the step body inline.
          if (lazyStepStart && !validatedStep) {
            const lazyData = data.eventData;
            const [inserted] = await tx
              .insert(Schema.steps)
              .values({
                tenantId,
                runId: effectiveRunId,
                stepId: data.correlationId,
                stepName: lazyData.stepName,
                input: lazyData.input as SerializedContent,
                status: "pending",
                attempt: 0,
                specVersion: effectiveSpecVersion,
              })
              .onConflictDoNothing()
              .returning({ stepId: Schema.steps.stepId });

            if (!inserted) {
              throw new EntityConflictError(`Step "${data.correlationId}" already created`);
            }

            // Replay still needs to observe step_created before
            // step_started. Because this synthetic event is in the same
            // transaction as the lazy step row and step_started event, we
            // cannot leave behind only one side of that materialization.
            // Spec 9 replay reads the creation off the start itself.
            if (!startCreatesStep) {
              try {
                await insertEventRow(tx, {
                  tenantId,
                  runId: effectiveRunId,
                  eventId: allocateEventId(tenantId, effectiveRunId),
                  correlationId: data.correlationId,
                  eventType: "step_created",
                  eventData: {
                    stepName: lazyData.stepName,
                    input: lazyData.input,
                  },
                  specVersion: effectiveSpecVersion,
                });
              } catch (error) {
                if (!isCorrelatedEventUniqueViolation(pgErrorOf(error).constraint, tenantId)) {
                  throw error;
                }
              }
            }
            stepCreatedLazily = true;
          }

          // A step already running keeps its owner while that delivery is in
          // flight. The runtime's ownership lease lapses after 860 s by default,
          // and a step message for the step can then be claimed on any replica:
          // step messages never take the run's gate (`run-gate.ts`), so nothing
          // holds one back while the orchestrator runs the step inline.
          // Starting it again there would run the body twice, so the restart
          // waits until the owner has ended. The owner's own recovery (a
          // redelivery of the same message) is not a second start.
          const ownerMessageId = ownerMessageIdOf(data.eventData);
          if (
            !stepCreatedLazily &&
            validatedStep?.status === "running" &&
            validatedStep.ownerMessageId !== null &&
            validatedStep.ownerMessageId !== ownerMessageId
          ) {
            const [current] = await tx
              .select({
                status: Schema.steps.status,
                owner: Schema.steps.ownerMessageId,
                startedAt: Schema.steps.startedAt,
              })
              .from(Schema.steps)
              .where(
                and(
                  eq(Schema.steps.tenantId, tenantId),
                  eq(Schema.steps.runId, effectiveRunId),
                  eq(Schema.steps.stepId, data.correlationId!),
                ),
              )
              .for("update")
              .limit(1);
            if (
              current?.status === "running" &&
              current.owner !== null &&
              current.owner !== ownerMessageId &&
              (await deliveryInFlight(tx, current.owner))
            ) {
              throw new TooEarlyError(
                `Cannot start step "${data.correlationId}": the delivery running it is still in flight`,
                { retryAfter: ownerRecheckSeconds(current.startedAt, now) },
              );
            }
          }

          // Retried steps may be scheduled for later. Keep this check inside
          // the transaction so the step_started write cannot slip past it.
          if (validatedStep?.retryAfter && validatedStep.retryAfter.getTime() > Date.now()) {
            throw new TooEarlyError(
              `Cannot start step "${data.correlationId}": retryAfter timestamp has not been reached yet`,
              {
                retryAfter: Math.ceil((validatedStep.retryAfter.getTime() - Date.now()) / 1000),
              },
            );
          }

          // The terminal-state guard is part of the UPDATE, not just the
          // earlier validation read. That closes the race where another
          // writer completes/fails the step between validation and start.
          const [stepValue] = await tx
            .update(Schema.steps)
            .set({
              status: "running",
              attempt: sql`${Schema.steps.attempt} + 1`,
              // Preserve the original first-start timestamp across retries or
              // overlapping starts.
              startedAt: sql`COALESCE(${Schema.steps.startedAt}, ${now.toISOString()})`,
              retryAfter: null,
              // A bare start (a queued step message) clears ownership, as the
              // runtime's own replay consumer reads it.
              ownerMessageId,
            })
            .where(
              and(
                eq(Schema.steps.tenantId, tenantId),
                eq(Schema.steps.runId, effectiveRunId),
                eq(Schema.steps.stepId, data.correlationId!),
                notInArray(Schema.steps.status, terminalStepStatuses),
              ),
            )
            .returning();

          if (stepValue) {
            step = deserializeStepError(compact(stepValue));
          } else {
            const [existing] = await tx
              .select({ status: Schema.steps.status })
              .from(Schema.steps)
              .where(
                and(
                  eq(Schema.steps.tenantId, tenantId),
                  eq(Schema.steps.runId, effectiveRunId),
                  eq(Schema.steps.stepId, data.correlationId!),
                ),
              )
              .limit(1);
            if (!existing) {
              throw new WorkflowWorldError(`Step "${data.correlationId}" not found`);
            }
            if (isTerminalStepStatus(existing.status)) {
              throw new EntityConflictError(
                `Cannot modify step in terminal state "${existing.status}"`,
              );
            }
          }

          // Allocate the step_started ULID only after the guarded step UPDATE
          // has acquired and passed the row lock. Without a sequence, this is
          // the local ordering guarantee we can provide: a writer blocked on
          // the step row will not carry an older event id into a later insert.
          const eventValue = await insertEventRow(tx, {
            tenantId,
            runId: effectiveRunId,
            eventId: allocateEventId(tenantId, effectiveRunId),
            correlationId: data.correlationId,
            eventType: data.eventType,
            eventData: storedEventData,
            specVersion: effectiveSpecVersion,
          });

          if (!eventValue) {
            throw new EntityConflictError(
              `step_started for step "${data.correlationId}" could not be created`,
            );
          }
          eventId = eventValue.eventId;
          return { createdAt: eventValue.createdAt };
        }, SLOT_INSERT_TRANSACTION);
      }

      // Handle step_completed event: update step status
      // Uses conditional UPDATE to prevent completing an already-terminal step.
      if (data.eventType === "step_completed") {
        const eventData = (data as any).eventData as { result?: any };
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set({
            status: "completed",
            output: eventData.result as SerializedContent | undefined,
            completedAt: now,
          })
          .where(
            and(
              eq(Schema.steps.tenantId, tenantId),
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!),
              notInArray(Schema.steps.status, terminalStepStatuses),
            ),
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        } else {
          // Step not updated - check if it exists and why
          const [existing] = await getStepForValidation.execute({
            runId: effectiveRunId,
            stepId: data.correlationId!,
          });
          if (!existing) {
            throw new WorkflowWorldError(`Step "${data.correlationId}" not found`);
          }
          if (isTerminalStepStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot modify step in terminal state "${existing.status}"`,
            );
          }
        }
      }

      // Handle step_failed event: terminal state with error
      // Uses conditional UPDATE to prevent failing an already-terminal step.
      if (data.eventType === "step_failed") {
        const eventData = (data as any).eventData as {
          error?: unknown;
        };
        // The error field is SerializedData (Uint8Array) produced by
        // dehydrateStepError. We store it verbatim in the error_cbor column;
        // consumers hydrate via hydrateStepError.
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set({
            status: "failed",
            error: eventData.error as SerializedData,
            completedAt: now,
          })
          .where(
            and(
              eq(Schema.steps.tenantId, tenantId),
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!),
              notInArray(Schema.steps.status, terminalStepStatuses),
            ),
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        } else {
          // Step not updated - check if it exists and why
          const [existing] = await getStepForValidation.execute({
            runId: effectiveRunId,
            stepId: data.correlationId!,
          });
          if (!existing) {
            throw new WorkflowWorldError(`Step "${data.correlationId}" not found`);
          }
          if (isTerminalStepStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot modify step in terminal state "${existing.status}"`,
            );
          }
        }
      }

      // Handle step_retrying event: sets status back to 'pending', records error
      // Uses conditional UPDATE to prevent retrying an already-terminal step.
      if (data.eventType === "step_retrying") {
        const eventData = (data as any).eventData as {
          error?: unknown;
          retryAfter?: Date;
        };
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set({
            status: "pending",
            error: eventData.error as SerializedData,
            retryAfter: eventData.retryAfter,
          })
          .where(
            and(
              eq(Schema.steps.tenantId, tenantId),
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!),
              notInArray(Schema.steps.status, terminalStepStatuses),
            ),
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        } else {
          // Step not updated - check if it exists and why
          const [existing] = await getStepForValidation.execute({
            runId: effectiveRunId,
            stepId: data.correlationId!,
          });
          if (!existing) {
            throw new WorkflowWorldError(`Step "${data.correlationId}" not found`);
          }
          if (isTerminalStepStatus(existing.status)) {
            throw new EntityConflictError(
              `Cannot modify step in terminal state "${existing.status}"`,
            );
          }
        }
      }

      // Handle hook_created event: create hook entity, or take a token over.
      // Uses prepared statement for token uniqueness check (performance optimization)
      if (data.eventType === "hook_created") {
        const eventData = (data as any).eventData as {
          token: string;
          metadata?: any;
          isWebhook?: boolean;
          isSystem?: boolean;
          tokenRetentionUntil?: Date;
          force?: boolean;
        };
        const hookId = data.correlationId!;
        // A run's start Hook is created by its admission (`run_created` stands
        // for its creation), never by a `hook_created`.
        if (isStartHookId(effectiveRunId, hookId)) {
          throw new WorkflowWorldError(
            `Hook "${hookId}" is the start Hook of run "${effectiveRunId}", created by its admission`,
            { status: 400 },
          );
        }

        // Check for duplicate token using prepared statement
        const [existingHook] = await getHookByToken.execute({
          token: eventData.token,
        });
        // Set when the creation ends in a `hook_conflict`: `null` for the plain
        // conflict of an unforced creation, a reason when a forced creation was
        // declined on purpose. Left `undefined` when the hook was created.
        let forceRefusedReason: "victim-spec-version" | null | undefined;
        // The run named on that `hook_conflict`: the owner the read above found,
        // or the one a forced takeover found holding the token when it declined.
        let conflictingRunId = existingHook?.runId;

        // The `hook_created` journals below are written before the generic
        // insert's try/catch, so they translate the concurrent-duplicate unique
        // violation themselves (two invocations of the same replay minting the
        // same correlationId), exactly as that catch does: the runtime's dedup
        // path expects EntityConflictError.
        const journaledHookCreated = async <T>(write: () => Promise<T>): Promise<T> => {
          try {
            return await write();
          } catch (err) {
            const pgErr = pgErrorOf(err);
            if (
              pgErr.code === "23505" &&
              isCorrelatedEventUniqueViolation(pgErr.constraint, tenantId)
            ) {
              throw new EntityConflictError(
                `hook_created for correlationId "${hookId}" already exists in run "${effectiveRunId}"`,
              );
            }
            throw err;
          }
        };

        const hookRow = (claimedFrom?: HookClaimedFrom) => ({
          tenantId,
          runId: effectiveRunId,
          hookId,
          token: eventData.token,
          metadata: eventData.metadata as SerializedContent,
          ownerId: "", // TODO: get from context
          projectId: "", // TODO: get from context
          environment: "", // TODO: get from context
          // Propagate specVersion from the event to the hook entity
          specVersion: effectiveSpecVersion,
          isWebhook: eventData.isWebhook,
          isSystem: eventData.isSystem ?? false,
          tokenRetentionUntil: eventData.tokenRetentionUntil,
          // Every Hook claims its token: the claim index, not the read above,
          // decides between concurrent creations (another run's Hook, or a
          // start Hook admission).
          claimsToken: true,
          ...(claimedFrom !== undefined ? { claimedFrom } : {}),
        });

        // The hook row and its `hook_created` row commit together. A token can
        // be force-claimed by another run the moment its row is visible, and
        // that takeover appends OUR `hook_disposed`; a `hook_created` journaled
        // after it would land behind its own disposal, a row no replay can
        // consume. One transaction makes that order unreachable: the takeover
        // locks this row, and its lock waits for this commit.
        //
        // Answers whether this creation claimed the token: false when another
        // Hook claimed it first, in which case nothing was written.
        const insertFreshHook = async (): Promise<boolean> => {
          const created = await journaledHookCreated(() =>
            drizzle.transaction(async (tx) => {
              await tx
                .delete(Schema.hooks)
                .where(
                  and(
                    eq(Schema.hooks.tenantId, tenantId),
                    hookTokenEquals(eventData.token),
                    exists(ownerRunIsTerminal),
                    hookRetentionEnded,
                  ),
                );
              const [hookValue] = await tx
                .insert(Schema.hooks)
                .values(hookRow())
                // Only a duplicate of this same hook (its id) is skipped; a
                // claim conflict raises, and is answered below.
                .onConflictDoNothing({ target: [Schema.hooks.tenantId, Schema.hooks.hookId] })
                .returning();
              const eventValue = await insertEventRow(tx, {
                tenantId,
                runId: effectiveRunId,
                eventId: getEventId(),
                correlationId: hookId,
                eventType: "hook_created",
                eventData: storedEventData,
                specVersion: effectiveSpecVersion,
              });
              if (!eventValue) {
                throw new EntityConflictError(
                  `hook_created for run "${effectiveRunId}" could not be created`,
                );
              }
              return { hookValue, eventValue };
            }, SLOT_INSERT_TRANSACTION),
          ).catch((err: unknown) => {
            if (isHookTokenClaimViolation(err)) return undefined;
            throw err;
          });
          if (!created) return false;
          if (created.hookValue) {
            hook = HookSchema.parse(compact(created.hookValue));
          }
          eventId = created.eventValue.eventId;
          value = { createdAt: created.eventValue.createdAt };
          return true;
        };
        // A creation that lost the token's claim to a concurrent one: the
        // winner has committed (the unique insert waited for it), so it is
        // visible now.
        const answerLostClaim = async (): Promise<void> => {
          const [owner] = await getHookByToken.execute({ token: eventData.token });
          if (!owner) {
            throw new WorkflowWorldError(
              `The hook token of run "${effectiveRunId}" changed owner while being claimed; retry`,
              { status: 503 },
            );
          }
          if (owner.runId === effectiveRunId && owner.hookId === hookId) {
            // A concurrent write of this same hook_created committed first: a
            // duplicate, not a conflict (see the same-hook path below).
            throw new EntityConflictError(`Hook "${hookId}" already created`);
          }
          forceRefusedReason = null;
          conflictingRunId = owner.runId;
        };

        if (existingHook) {
          // Idempotency: if the existing hook is the *same* (runId, hookId)
          // we are trying to create, this is either a duplicate / replayed
          // processing of the same hook_created (not a real conflict), or
          // a hook row whose `hook_created` event is missing.
          // Distinguish by checking whether the `hook_created` event actually
          // exists in the event log:
          //   - exists → real duplicate: throw EntityConflictError so the
          //     runtime's concurrent-replay catch path (matching the
          //     step_created path) swallows it, instead of producing a
          //     self-conflict in the event log that would later replay
          //     as HookConflictError.
          //     See https://github.com/vercel/workflow/issues/2283.
          //   - missing → orphaned hook row (crash between hook INSERT
          //     and events INSERT): skip the hook insert (the existing
          //     row already has the desired state) and fall through to
          //     the events INSERT below, completing the partial write.
          if (existingHook.runId === effectiveRunId && existingHook.hookId === hookId) {
            const [existingEvent] = await getHookCreatedEvent.execute({
              runId: effectiveRunId,
              correlationId: hookId,
              eventType: "hook_created",
            });
            if (existingEvent) {
              throw new EntityConflictError(`Hook "${hookId}" already created`);
            }
            // Orphaned hook row: hook row exists but no hook_created
            // event in the log. Skip the hook insert below (the row
            // already exists with our (runId, hookId)) and let the
            // outer code path emit the hook_created event, completing
            // the partial write. We also re-fetch the existing hook
            // row so the EventResult carries the actual persisted
            // entity rather than `undefined`.
            const [recoveredHookValue] = await drizzle
              .select()
              .from(Schema.hooks)
              .where(and(eq(Schema.hooks.tenantId, tenantId), eq(Schema.hooks.hookId, hookId)))
              .limit(1);
            if (recoveredHookValue) {
              hook = HookSchema.parse(compact(recoveredHookValue));
            }
          } else if (eventData.force !== true) {
            forceRefusedReason = null;
          } else {
            // `createHook({ experimental_force: true })`: take the token over.
            // One transaction, in the order the World contract and upstream's
            // world-postgres use (`WorldCapabilities.hookForceClaim`): the
            // victim's `hook_disposed{forceClaimedBy}` row first, then its hook
            // row deleted, then ours inserted with `claimedFrom`, then our
            // `hook_created`. The victim's hook row lock is what a concurrent
            // `hook_received` blocks on, so a delivery that resolved the victim
            // either commits before this transaction -- ordered before the
            // disposal -- or finds the row gone and is redirected
            // (`forceClaimRefusal`). A finished victim holding a retained token
            // gets no row: it has no reader to strand.
            //
            // The owner is re-resolved BY TOKEN inside the transaction rather
            // than taken from the read above. Two claimers racing for one token
            // both read owner A, and whichever commits second must find the row
            // the first one inserted and take the token from THAT run (the chain
            // `v -> c1 -> c2`), or find the token free if A released it
            // meanwhile.
            //
            // Lock order: the victim's RUN row, then its HOOK row -- the order
            // `hook_received` takes (run, then hook), so a delivery racing this
            // takeover on the same victim queues behind it instead of
            // deadlocking with it. The owner is read unlocked to learn which run
            // row to lock; if the hook row, once locked, names a different
            // owner, the token changed hands in between and the transaction
            // restarts, a bounded number of times.
            //
            // Every predicate is tenant-scoped: a token is only ever taken from
            // a run in this tenant, whatever another tenant holds under the same
            // string.
            const OWNER_CHANGED = Symbol("owner changed before lock");
            const takeoverAttempt = () =>
              drizzle.transaction(async (tx) => {
                const [candidate] = await tx
                  .select({ runId: Schema.hooks.runId, hookId: Schema.hooks.hookId })
                  .from(Schema.hooks)
                  .where(and(eq(Schema.hooks.tenantId, tenantId), hookTokenEquals(eventData.token)))
                  .limit(1);
                if (!candidate) {
                  return { kind: "free" as const };
                }
                const [victimRun] = await tx
                  .select({
                    status: Schema.runs.status,
                    workflowName: Schema.runs.workflowName,
                    deploymentId: Schema.runs.deploymentId,
                    specVersion: Schema.runs.specVersion,
                  })
                  .from(Schema.runs)
                  .where(
                    and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, candidate.runId)),
                  )
                  .for("update")
                  .limit(1);
                const [locked] = await tx
                  .select({
                    hook: Schema.hooks,
                    // Same clock and the same reading as `hookRetentionEnded`.
                    retained: sql<boolean>`coalesce(${Schema.hooks.tokenRetentionUntil} > now(), false)`,
                  })
                  .from(Schema.hooks)
                  .where(and(eq(Schema.hooks.tenantId, tenantId), hookTokenEquals(eventData.token)))
                  .for("update")
                  .limit(1);
                if (!locked) {
                  return { kind: "free" as const };
                }
                const victim = locked.hook;
                if (victim.runId !== candidate.runId || victim.hookId !== candidate.hookId) {
                  throw OWNER_CHANGED;
                }
                if (victim.runId === effectiveRunId && victim.hookId === hookId) {
                  // A concurrent invocation of this same creation committed first;
                  // its `hook_created` is already journaled with the row.
                  return { kind: "owned" as const };
                }
                const victimRunning =
                  victimRun !== undefined && !isTerminalWorkflowRunStatus(victimRun.status);
                // A finished owner whose retention has lapsed does not hold the
                // token (the `available` reading every by-token lookup uses), so
                // this is an ordinary creation, not a takeover with a
                // `claimedFrom` that names a run nobody can still reach.
                if (victimRun !== undefined && !victimRunning && !locked.retained) {
                  return { kind: "free" as const };
                }
                // A running victim must be able to READ the disposal about to land
                // in its log. A runtime below SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM
                // takes `hook_disposed{forceClaimedBy}` for its own `dispose()` and
                // leaves `await hook` pending forever, so it is not taken from: the
                // claimer gets the ordinary conflict, marked so its runtime knows
                // the World declined on purpose. Decided from the victim's
                // persisted version, never this request's. Nothing is written.
                if (
                  victimRunning &&
                  (victimRun.specVersion ?? SPEC_VERSION_LEGACY) <
                    SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM
                ) {
                  return {
                    kind: "refused" as const,
                    reason: "victim-spec-version" as const,
                    conflictingRunId: victim.runId,
                  };
                }
                // Wake-targeting fields only for a victim that is still running:
                // a finished one has nothing to wake. Without them the claimer's
                // runtime skips the wake.
                const claimedFrom: HookClaimedFrom = {
                  runId: victim.runId,
                  hookId: victim.hookId,
                  ...(victimRunning && {
                    workflowName: victimRun.workflowName,
                    deploymentId: victimRun.deploymentId,
                    ...(victimRun.specVersion !== null && {
                      runSpecVersion: victimRun.specVersion,
                    }),
                  }),
                };
                if (victimRunning) {
                  const disposed = await insertEventRow(tx, {
                    tenantId,
                    runId: victim.runId,
                    eventId: allocateEventId(tenantId, victim.runId),
                    correlationId: victim.hookId,
                    eventType: "hook_disposed",
                    eventData: {
                      token: eventData.token,
                      forceClaimedBy: { runId: effectiveRunId, hookId },
                    },
                    specVersion: victimRun.specVersion ?? effectiveSpecVersion,
                  });
                  if (!disposed) {
                    throw new EntityConflictError(
                      `hook_disposed for run "${victim.runId}" could not be created`,
                    );
                  }
                }
                await tx
                  .delete(Schema.hooks)
                  .where(
                    and(
                      eq(Schema.hooks.tenantId, tenantId),
                      eq(Schema.hooks.hookId, victim.hookId),
                    ),
                  );
                const [inserted] = await tx
                  .insert(Schema.hooks)
                  .values(hookRow(claimedFrom))
                  .returning();
                // Our `hook_created`, in the same transaction as the takeover: a
                // later claimer taking the token from THIS hook appends our
                // `hook_disposed`, and it must come after this row (see
                // `insertFreshHook`). It carries the wake-targeting fields so a
                // replay of the claimer can republish the victim's wake from the
                // log alone.
                const journaledEventData = {
                  ...(storedEventData as Record<string, unknown>),
                  forceClaimedFrom: claimedFrom,
                };
                const journaled = await insertEventRow(tx, {
                  tenantId,
                  runId: effectiveRunId,
                  eventId: getEventId(),
                  correlationId: hookId,
                  eventType: "hook_created",
                  eventData: journaledEventData,
                  specVersion: effectiveSpecVersion,
                });
                if (!journaled) {
                  throw new EntityConflictError(
                    `hook_created for run "${effectiveRunId}" could not be created`,
                  );
                }
                return { kind: "taken" as const, inserted, journaled, journaledEventData };
              }, SLOT_INSERT_TRANSACTION);

            const MAX_OWNER_CHANGES = 5;
            const takeover = await journaledHookCreated(async () => {
              for (let attempt = 0; ; attempt++) {
                try {
                  return await takeoverAttempt();
                } catch (err) {
                  // A start Hook admission (or another creation) that claimed
                  // the token between the victim's delete and our insert has
                  // changed the owner too: re-resolve it.
                  if (err !== OWNER_CHANGED && !isHookTokenClaimViolation(err)) throw err;
                  if (attempt >= MAX_OWNER_CHANGES) {
                    throw new WorkflowWorldError(
                      `Hook token "${eventData.token}" changed owner ${String(attempt + 1)} times while being force-claimed; retry`,
                      { status: 503 },
                    );
                  }
                }
              }
            });
            switch (takeover.kind) {
              case "free":
                // The token was released between the read above and the
                // transaction: an ordinary creation after all.
                if (!(await insertFreshHook())) await answerLostClaim();
                break;
              case "owned":
                throw new EntityConflictError(`Hook "${hookId}" already created`);
              case "refused":
                forceRefusedReason = takeover.reason;
                conflictingRunId = takeover.conflictingRunId;
                break;
              case "taken":
                if (takeover.inserted) {
                  hook = HookSchema.parse(compact(takeover.inserted));
                }
                storedEventData = takeover.journaledEventData;
                eventId = takeover.journaled.eventId;
                value = { createdAt: takeover.journaled.createdAt };
                break;
            }
          }
        } else if (!(await insertFreshHook())) {
          await answerLostClaim();
        }

        if (forceRefusedReason !== undefined) {
          // Cross-hook / cross-run conflict: a different (runId, hookId) holds
          // this token, or a forced creation the takeover above declined.
          // Create a hook_conflict event instead of throwing 409 — this lets
          // the workflow continue and fail gracefully when the hook is awaited.
          const conflictEventData = {
            token: eventData.token,
            conflictingRunId,
            ...(forceRefusedReason !== null && { forceRefusedReason }),
          };
          const conflictValue = await insertEventRow(drizzle, {
            tenantId,
            runId: effectiveRunId,
            eventId: getEventId(),
            correlationId: hookId,
            eventType: "hook_conflict",
            eventData: conflictEventData,
            specVersion: effectiveSpecVersion,
          });

          if (!conflictValue) {
            throw new EntityConflictError(
              `hook_conflict for run "${effectiveRunId}" could not be created`,
            );
          }
          const conflictEventId = conflictValue.eventId;
          eventId = conflictEventId;

          const conflictResult = {
            eventType: "hook_conflict" as const,
            correlationId: hookId,
            eventData: conflictEventData,
            ...conflictValue,
            runId: effectiveRunId,
            eventId: conflictEventId,
          };
          const parsedConflict = EventSchema.parse(conflictResult);
          const resolveData = params?.resolveData ?? "all";
          return {
            event: stripEventDataRefs(parsedConflict, resolveData),
            run,
            step,
            hook: undefined,
            ...(run ? { maxEvents: getMaxEventsPerRun() } : {}),
          };
        }
      }

      // Handle hook_disposed event: delete the hook entity and append the
      // disposal in ONE transaction.
      //
      // `DELETE ... RETURNING` ensures only one concurrent caller succeeds: no
      // row back means the hook was already disposed, by its run or by a
      // takeover. The delete also takes the hook row's lock, and the transaction
      // holds it until the `hook_disposed` row exists. Committed separately, the
      // lock would be released at the delete's own autocommit, leaving a window
      // for a resume to pass its existence check and land its
      // `hook_received` AFTER this disposal -- an order no replay can consume,
      // which strands the delivery and ends the run in a corrupted-log failure.
      // It is the same ordering the force-claim takeover gives the disposal it
      // writes for another run.
      if (data.eventType === "hook_disposed" && data.correlationId) {
        const disposedHookId = data.correlationId;
        value = await drizzle.transaction(async (tx) => {
          const [deleted] = await tx
            .delete(Schema.hooks)
            .where(
              and(eq(Schema.hooks.tenantId, tenantId), eq(Schema.hooks.hookId, disposedHookId)),
            )
            .returning({ hookId: Schema.hooks.hookId });
          if (!deleted) {
            throw new EntityConflictError(`Hook "${disposedHookId}" already disposed`);
          }
          // Allocated only after the lock is held, matching hook_received: a
          // writer that had to wait must not carry an earlier position into a
          // later insert.
          const eventValue = await insertEventRow(tx, {
            tenantId,
            runId: effectiveRunId,
            eventId: getEventId(),
            correlationId: disposedHookId,
            eventType: data.eventType,
            eventData: storedEventData,
            specVersion: effectiveSpecVersion,
          });
          if (!eventValue) {
            throw new EntityConflictError(
              `hook_disposed for hook "${disposedHookId}" could not be created`,
            );
          }
          eventId = eventValue.eventId;
          return { createdAt: eventValue.createdAt };
        }, SLOT_INSERT_TRANSACTION);
      }

      // Handle wait_created event: create wait entity
      if (data.eventType === "wait_created") {
        const eventData = (data as any).eventData as {
          resumeAt?: Date;
        };
        const waitId = `${effectiveRunId}-${data.correlationId}`;
        const [waitValue] = await drizzle
          .insert(Schema.waits)
          .values({
            tenantId,
            waitId,
            runId: effectiveRunId,
            status: "waiting",
            resumeAt: eventData.resumeAt,
            specVersion: effectiveSpecVersion,
          })
          .onConflictDoNothing()
          .returning();
        if (waitValue) {
          wait = {
            waitId: waitValue.waitId,
            runId: waitValue.runId,
            status: waitValue.status,
            resumeAt: waitValue.resumeAt ?? undefined,
            completedAt: waitValue.completedAt ?? undefined,
            createdAt: waitValue.createdAt,
            updatedAt: waitValue.updatedAt,
            specVersion: waitValue.specVersion ?? undefined,
          };
        } else {
          throw new EntityConflictError(`Wait "${data.correlationId}" already exists`);
        }
      }

      // Handle wait_completed event: transition wait to 'completed'
      // Uses conditional UPDATE to reject duplicate completions (same pattern as step_completed)
      if (data.eventType === "wait_completed") {
        const waitId = `${effectiveRunId}-${data.correlationId}`;
        const [waitValue] = await drizzle
          .update(Schema.waits)
          .set({
            status: "completed",
            completedAt: now,
          })
          .where(
            and(
              eq(Schema.waits.tenantId, tenantId),
              eq(Schema.waits.waitId, waitId),
              eq(Schema.waits.status, "waiting"),
            ),
          )
          .returning();
        if (waitValue) {
          wait = {
            waitId: waitValue.waitId,
            runId: waitValue.runId,
            status: waitValue.status,
            resumeAt: waitValue.resumeAt ?? undefined,
            completedAt: waitValue.completedAt ?? undefined,
            createdAt: waitValue.createdAt,
            updatedAt: waitValue.updatedAt,
            specVersion: waitValue.specVersion ?? undefined,
          };
        } else {
          // Wait not updated - check if it exists and why
          const [existing] = await getWaitForValidation.execute({
            waitId,
          });
          if (!existing) {
            throw new WorkflowWorldError(`Wait "${data.correlationId}" not found`);
          }
          if (existing.status === "completed") {
            throw new EntityConflictError(`Wait "${data.correlationId}" already completed`);
          }
        }
      }

      // Handle hook_received: append the event only while the run is non-terminal.
      // `hook_received` has no branch in the terminal-run guard above — it neither
      // transitions the run nor creates an entity — so without this the generic
      // INSERT below would happily append it after a concurrent run_completed /
      // run_failed / run_cancelled had already committed. `FOR UPDATE` takes the
      // run row lock inside this transaction, so it blocks on any in-flight
      // terminal transition (which locks the same row) and then sees the
      // post-commit status. Same linearization step_started gets from its guarded
      // UPDATE.
      if (data.eventType === "hook_received") {
        value = await drizzle.transaction(async (tx) => {
          const [runRow] = await tx
            .select({ status: Schema.runs.status })
            .from(Schema.runs)
            .where(and(eq(Schema.runs.tenantId, tenantId), eq(Schema.runs.runId, effectiveRunId)))
            .for("update")
            .limit(1);
          if (!runRow) {
            throw new WorkflowRunNotFoundError(effectiveRunId);
          }
          if (isTerminalWorkflowRunStatus(runRow.status)) {
            throw new RunExpiredError(
              `Workflow run "${effectiveRunId}" is already in terminal state "${runRow.status}"`,
            );
          }
          // Re-check the hook under its own row lock, for the ordering the
          // unlocked existence read near the top of `create` cannot settle.
          // `FOR UPDATE` blocks on a disposer's DELETE -- the run's own
          // `hook_disposed`, or another run's force-claim -- which holds that
          // lock until its `hook_disposed` row is committed, then re-evaluates:
          // either this delivery got the lock first and its `hook_received` is
          // ordered BEFORE the disposal, or the disposer did and the row is gone
          // and this delivery is refused. The one unreachable order is the one
          // that corrupts the run: a `hook_received` journaled behind its hook's
          // `hook_disposed`, which no replay can consume.
          //
          // Under READ COMMITTED (SLOT_INSERT_TRANSACTION) a locked read of a
          // row deleted by the transaction it waited on returns no row rather
          // than raising, so the refusal needs no serialization-failure handling.
          if (data.correlationId) {
            const [liveHook] = await tx
              .select({ hookId: Schema.hooks.hookId })
              .from(Schema.hooks)
              .where(
                and(
                  eq(Schema.hooks.tenantId, tenantId),
                  eq(Schema.hooks.hookId, data.correlationId),
                ),
              )
              .for("update")
              .limit(1);
            if (!liveHook) {
              // Gone. If THIS hook was taken over, the delivery is a redirect,
              // not a drop; see `forceClaimRefusal`.
              const refusal = await forceClaimRefusal(
                tx,
                tenantId,
                effectiveRunId,
                data.correlationId,
                storedEventData,
              );
              if (refusal) throw refusal;
              throw new HookNotFoundError(data.correlationId);
            }
          }
          const eventValue = await insertEventRow(tx, {
            tenantId,
            runId: effectiveRunId,
            eventId: allocateEventId(tenantId, effectiveRunId),
            correlationId: data.correlationId,
            eventType: data.eventType,
            eventData: storedEventData,
            specVersion: effectiveSpecVersion,
          });
          if (!eventValue) {
            throw new EntityConflictError(
              `hook_received for hook "${data.correlationId}" could not be created`,
            );
          }
          eventId = eventValue.eventId;
          return { createdAt: eventValue.createdAt };
        }, SLOT_INSERT_TRANSACTION);
      }

      try {
        if (!value) {
          const inserted = await insertEventRow(drizzle, {
            tenantId,
            runId: effectiveRunId,
            eventId: getEventId(),
            correlationId: data.correlationId,
            eventType: data.eventType,
            eventData: storedEventData,
            specVersion: effectiveSpecVersion,
          });
          if (inserted) {
            eventId = inserted.eventId;
            value = { createdAt: inserted.createdAt };
          }
        }
      } catch (err) {
        // Translate unique-violation on the correlated-event partial index
        // into EntityConflictError
        // so the runtime's existing dedup catch path can handle it. Without
        // this, two concurrent invocations producing identical
        // correlationIds (e.g. snapshot runtime deterministic ULIDs) would
        // surface as unhandled DB errors instead of dedup signals.
        // Drizzle wraps the underlying pg error in DrizzleQueryError; the
        // pg error (with .code === '23505') lives on .cause. We additionally
        // gate on the violated constraint name so other 23505 violations on
        // these event types (e.g. the events primary key, or any future
        // unique constraint we might add) don't get misclassified as a
        // correlationId conflict.
        const isDeduplicatedCorrelatedEvent =
          isChildEntityCreationEventType(data.eventType) ||
          (data.eventType === "attr_set" && data.eventData.writer.type === "workflow");
        const pgErr = pgErrorOf(err);
        const pgCode = pgErr.code;
        const pgConstraint = pgErr.constraint;
        if (
          isDeduplicatedCorrelatedEvent &&
          pgCode === "23505" &&
          isCorrelatedEventUniqueViolation(pgConstraint, tenantId)
        ) {
          throw new EntityConflictError(
            `${data.eventType} for correlationId "${data.correlationId}" already exists in run "${effectiveRunId}"`,
          );
        }
        throw err;
      }
      if (!value || !eventId) {
        throw new EntityConflictError(
          `${data.eventType} for run "${effectiveRunId}" could not be created`,
        );
      }
      const result = {
        ...data,
        ...value,
        runId: effectiveRunId,
        eventId,
        ...(storedEventData !== undefined ? { eventData: storedEventData } : {}),
      };
      // Strip eventData leaked by ...data spread for run_started events.
      // The eventData (run input for resilient start) belongs on
      // run_created only; storedEventData is already undefined above.
      if (data.eventType === "run_started") {
        delete (result as any).eventData;
      }
      const parsed = EventSchema.parse(result);
      const resolveData = params?.resolveData ?? "all";

      // For run_started: include all events so the runtime can skip
      // the initial events.list call and reduce TTFB.
      let eventPage: PaginatedResponse<Event> | undefined;

      // `sinceCursor` and skipped-slot reporting share the same response
      // fields. The cursor delta wins because it is a strict superset and is
      // the only response that can safely advance the caller's cursor.
      if (params?.eventCount !== undefined && typeof params.sinceCursor !== "string") {
        const report = await reportSkippedSlots(
          drizzle,
          tenantId,
          effectiveRunId,
          parsed.eventId,
          params.eventCount,
          resolveData,
        );
        if (report) {
          eventPage = {
            data: report.events,
            cursor: null,
            hasMore: report.hasMore,
          };
        }
      }

      if (data.eventType === "run_started" && run && !params?.skipPreload) {
        const eventRows = await drizzle
          .select()
          .from(Schema.events)
          .where(and(eq(Schema.events.tenantId, tenantId), eq(Schema.events.runId, effectiveRunId)))
          .orderBy(Schema.events.eventId);
        const allEvents = eventRows.map((e) => {
          const parsed = parseStoredEvent(e);
          return stripEventDataRefs(parsed, resolveData);
        });
        eventPage = {
          data: allEvents,
          cursor: allEvents.at(-1)?.eventId ?? null,
          hasMore: false,
        };
      }

      if (typeof params?.sinceCursor === "string") {
        eventPage = await readEventDelta(
          drizzle,
          tenantId,
          effectiveRunId,
          params.sinceCursor,
          resolveData,
        );
      }

      // Honor `$retention: 0` now that the terminal event row is written: that
      // event is itself payload-bearing (`run_completed` carries the output), so
      // this is the first point a purge covers the whole run. `run` is set on a
      // terminal event only by the writer whose conditional UPDATE won, so this
      // fires once per run; the idempotent `run_cancelled` returned earlier.
      // The response below is a pre-purge snapshot, as upstream's is.
      if (
        run &&
        isTerminalRunEventType(data.eventType) &&
        isTerminalWorkflowRunStatus(run.status)
      ) {
        await purgeRunUserDataIfZeroRetention(
          drizzle,
          tenantId,
          effectiveRunId,
          run.attributes,
          now,
        );
      }

      const eventResult: EventResult = {
        event: stripEventDataRefs(parsed, resolveData),
        run,
        step,
        hook,
        wait,
        ...(stepCreatedLazily ? { stepCreated: true } : {}),
        ...(run ? { maxEvents: getMaxEventsPerRun() } : {}),
      };
      if (!eventPage) {
        return eventResult;
      }
      return {
        ...eventResult,
        events: eventPage.data,
        cursor: eventPage.cursor,
        hasMore: eventPage.hasMore,
      };
    },
    async get(runId: string, eventId: string, params?: GetEventParams): Promise<Event> {
      const [value] = await drizzle
        .select()
        .from(events)
        .where(
          and(
            eq(Schema.events.tenantId, tenantId),
            and(eq(events.runId, runId), eq(events.eventId, eventId)),
          ),
        )
        .limit(1);

      if (!value) {
        throw new WorkflowWorldError(`Event not found: ${eventId}`);
      }

      const parsed = parseStoredEvent(value);
      const resolveData = params?.resolveData ?? "all";
      return stripEventDataRefs(parsed, resolveData);
    },
    async list(params: ListEventsParams): Promise<PaginatedResponse<Event>> {
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder || "asc";
      const order =
        sortOrder === "desc"
          ? { by: desc(events.eventId), compare: lt }
          : { by: events.eventId, compare: gt };
      const all = await drizzle
        .select()
        .from(events)
        .where(
          and(
            eq(Schema.events.tenantId, tenantId),
            eq(events.runId, params.runId),
            map(params.pagination?.cursor, (c) => order.compare(events.eventId, c)),
          ),
        )
        .orderBy(order.by)
        .limit(limit + 1);

      const values = all.slice(0, limit);

      const resolveData = params?.resolveData ?? "all";
      return {
        data: values.map((v) => {
          const parsed = parseStoredEvent(v);
          return stripEventDataRefs(parsed, resolveData);
        }),
        cursor: values.at(-1)?.eventId ?? null,
        hasMore: all.length > limit,
      };
    },
    /**
     * Run-scoped as well as tenant-scoped: `runId` is required on the params.
     *
     * This narrows results rather than just restating them, and hooks are the
     * case that proves it. The hook-existence lookup ahead of `hook_received` is
     * keyed `(tenant_id, hook_id)` with no run in it, so a hook created under one
     * run can be received under another — leaving one correlationId with events
     * owned by two different runs; each run sees only its own. Steps cannot produce that shape
     * (`workflow_steps` is keyed `(tenant_id, step_id)` and every step event is
     * written under the owning run), which is why hooks are where the change is
     * observable. See the cross-run coverage in `storage.events.test.ts`.
     */
    async listByCorrelationId(params) {
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder || "asc";
      const order =
        sortOrder === "desc"
          ? { by: desc(events.eventId), compare: lt }
          : { by: events.eventId, compare: gt };
      const all = await drizzle
        .select()
        .from(events)
        .where(
          and(
            eq(Schema.events.tenantId, tenantId),
            eq(events.runId, params.runId),
            eq(events.correlationId, params.correlationId),
            map(params.pagination?.cursor, (c) => order.compare(events.eventId, c)),
          ),
        )
        .orderBy(order.by)
        .limit(limit + 1);

      const values = all.slice(0, limit);

      const resolveData = params?.resolveData ?? "all";
      return {
        data: values.map((v) => {
          const parsed = parseStoredEvent(v);
          return stripEventDataRefs(parsed, resolveData);
        }),
        cursor: values.at(-1)?.eventId ?? null,
        hasMore: all.length > limit,
      };
    },
  };
}

export function createHooksStorage(drizzle: Drizzle, tenantId: string): Storage["hooks"] {
  const { hooks, runs } = Schema;
  /**
   * A token resolves while its retention is still in the future, even though the
   * owning run has finished — that is what retention is for. Without the
   * retention clause a retained hook would be found only for as long as its run
   * was live, which is the behaviour retention exists to change.
   *
   * Scoped by tenant as well as token: guessing another tenant's token resolves
   * to nothing rather than to their hook.
   */
  const ownerRunIsTerminal = drizzle
    .select({ runId: runs.runId })
    .from(runs)
    .where(
      and(
        eq(runs.tenantId, tenantId),
        eq(runs.runId, hooks.runId),
        inArray(runs.status, TERMINAL_WORKFLOW_RUN_STATUSES),
      ),
    );
  const available = or(gt(hooks.tokenRetentionUntil, sql`now()`), notExists(ownerRunIsTerminal));
  const getByToken = drizzle
    .select()
    .from(hooks)
    .where(
      and(
        eq(Schema.hooks.tenantId, tenantId),
        hookTokenEquals(sql.placeholder("token")),
        available,
      ),
    )
    .limit(1)
    .prepare("workflow_hooks_get_by_token");

  return {
    async get(hookId, params) {
      const [value] = await drizzle
        .select()
        .from(hooks)
        .where(and(eq(Schema.hooks.tenantId, tenantId), eq(hooks.hookId, hookId), available))
        .limit(1);
      // Upstream dereferences this row unguarded, so a missing hook surfaces as
      // a TypeError instead of the documented error. `getByToken` directly
      // below does guard; match it.
      if (!value) {
        throw new HookNotFoundError(hookId);
      }
      const parsed = HookSchema.parse(compact(value));
      parsed.isWebhook ??= true;
      const resolveData = params?.resolveData ?? "all";
      return filterHookData(parsed, resolveData);
    },
    async getByToken(token, params) {
      const [value] = await getByToken.execute({ token });
      if (!value) {
        throw new HookNotFoundError(token);
      }
      const parsed = HookSchema.parse(compact(value));
      parsed.isWebhook ??= true;
      const resolveData = params?.resolveData ?? "all";
      return filterHookData(parsed, resolveData);
    },
    async list(params: ListHooksParams) {
      const limit = params?.pagination?.limit ?? 100;
      const fromCursor = params?.pagination?.cursor;
      const sortOrder = params?.pagination?.sortOrder ?? "asc";
      const orderFn = sortOrder === "asc" ? asc : desc;
      const cursorFn = sortOrder === "asc" ? gt : lt;
      const all = await drizzle
        .select()
        .from(hooks)
        .where(
          and(
            eq(Schema.hooks.tenantId, tenantId),
            available,
            map(params.runId, (id) => eq(hooks.runId, id)),
            map(fromCursor, (c) => cursorFn(hooks.hookId, c)),
          ),
        )
        .orderBy(orderFn(hooks.hookId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? "all";
      return {
        data: values.map((v) => {
          const parsed = HookSchema.parse(compact(v));
          return filterHookData(parsed, resolveData);
        }),
        cursor: values.at(-1)?.hookId ?? null,
        hasMore,
      };
    },
  };
}

export function createStepsStorage(drizzle: Drizzle, tenantId: string): Storage["steps"] {
  const { steps } = Schema;

  return {
    get: (async (runId, stepId, params) => {
      const [value] = await drizzle
        .select()
        .from(steps)
        .where(
          and(
            eq(Schema.steps.tenantId, tenantId),
            and(eq(steps.runId, runId), eq(steps.stepId, stepId)),
          ),
        )
        .limit(1);

      if (!value) {
        throw new WorkflowWorldError(`Step not found: ${stepId}`);
      }
      const deserialized = deserializeStepError(compact(value));
      const parsed = StepSchema.parse(deserialized);
      const resolveData = params?.resolveData ?? "all";
      return filterStepData(parsed, resolveData);
    }) as Storage["steps"]["get"],
    list: (async (params) => {
      const limit = params?.pagination?.limit ?? 20;
      const fromCursor = params?.pagination?.cursor;

      const all = await drizzle
        .select()
        .from(steps)
        .where(
          and(
            eq(Schema.steps.tenantId, tenantId),
            eq(steps.runId, params.runId),
            map(fromCursor, (c) => lt(steps.stepId, c)),
          ),
        )
        .orderBy(desc(steps.stepId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? "all";
      return {
        data: values.map((v) => {
          const deserialized = deserializeStepError(compact(v));
          const parsed = StepSchema.parse(deserialized);
          return filterStepData(parsed, resolveData);
        }),
        hasMore,
        cursor: values.at(-1)?.stepId ?? null,
      };
    }) as Storage["steps"]["list"],
  };
}

function filterStepData(step: Step, resolveData: "none"): StepWithoutData;
function filterStepData(step: Step, resolveData: "all"): Step;
function filterStepData(step: Step, resolveData: ResolveData): Step | StepWithoutData;
function filterStepData(step: Step, resolveData: ResolveData): Step | StepWithoutData {
  if (resolveData === "none") {
    const { input: _, output: __, ...rest } = step;

    return { input: undefined, output: undefined, ...rest };
  }
  return step;
}

function filterRunData(run: WorkflowRun, resolveData: "none"): WorkflowRunWithoutData;
function filterRunData(run: WorkflowRun, resolveData: "all"): WorkflowRun;
function filterRunData(
  run: WorkflowRun,
  resolveData: ResolveData,
): WorkflowRun | WorkflowRunWithoutData;
function filterRunData(
  run: WorkflowRun,
  resolveData: ResolveData,
): WorkflowRun | WorkflowRunWithoutData {
  if (resolveData === "none") {
    const { input: _, output: __, ...rest } = run;

    return { input: undefined, output: undefined, ...rest };
  }
  return run;
}

function filterHookData(hook: Hook, resolveData: ResolveData): Hook {
  if (resolveData === "none" && "metadata" in hook) {
    const { metadata: _, ...rest } = hook;

    return { metadata: undefined, ...rest };
  }
  return hook;
}
