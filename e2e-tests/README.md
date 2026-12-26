# Real-eve-agent end-to-end

Builds an actual eve agent with `eve build`, points it at this package as its
World, starts it, and drives one real agent turn through eve's own session API —
then asserts what that turn wrote into the World.

## How this differs from `conformance/`

They are two halves and neither replaces the other.

`conformance/` runs upstream's `@workflow/world-testing` suite. That harness ships
its **own** bundled runtime (a ~5 MB esbuild bundle of the workflow runtime), so it
proves this World satisfies the spec — but it says nothing about any particular
eve release, because it never loads one.

This suite is the other direction: it proves a **released eve** can resolve, bundle
and drive this World. It installs `eve@<version>` for real, runs `eve build`, and
boots the built server.

## Why it drives an agent turn rather than a hand-written workflow

Because that is how a real agent uses a World.

`eve info` reports exactly one workflow — `workflow//eve//workflowEntry`, compiled
from eve's own execution module. User-authored `"use workflow"` functions are not
part of eve's compile surface: `workflows/` is not a recognised agent directory
(eve warns `discover/unsupported-directory`), and the compiled agent manifest has
no workflow registry. A hand-written `"use workflow"` function in an agent is just
an async function — it returns the right answer and persists nothing, which is a
convincing-looking way to test nothing at all.

eve's agent turn, by contrast, _is_ a durable workflow. One turn produces three
runs (`workflowEntry`, `turnWorkflow`, and a `sessionTimeoutWorkflow` that gets
cancelled), plus steps, hooks and a wait — so it exercises storage, the step
lifecycle, the hook lifecycle, the wait table and the queue in one go.

## Why no model credentials

The turn's model call fails with an AI Gateway auth error, and that is fine: by
then eve has already written its runs, steps, hooks and waits through the World.
Requiring credentials would make the suite unrunnable in CI without adding a single
assertion about _this_ package.

## Running it

```bash
WORKFLOW_WORLD_E2E_URL=postgres://user:pass@127.0.0.1:5432/postgres pnpm run test:e2e

# Run one enabled version, as each CI matrix job does.
EVE_VERSION=1.0.0 WORKFLOW_WORLD_E2E_URL=postgres://user:pass@127.0.0.1:5432/postgres pnpm run test:e2e
```

The URL is used both to create the per-version database and, rewritten, to connect
to it. Skips cleanly when unset. With no `EVE_VERSION`, a local run covers every
enabled entry; CI passes the matrix value so each named job builds exactly one
release. An unknown or disabled value fails instead of silently running nothing.

Each enabled eve version costs an `npm install` plus a full `eve build`, so
`eve-versions.mts` enables them deliberately rather than all at once. This
package pins the `@workflow/*` set eve 1.28.0 bundles, the Workflow 5.13 runtime
(core 5.13.2, world 5.5.3, world-local 5.7.3). The matrix also runs one release
of each older set Eveland still hosts: eve 1.0.0 (core 5.5.0, world 5.2.0,
world-local 5.3.0), 1.1.0 (core 5.6.1), 1.3.0 (core 5.7.0), 1.7.0 (core
5.8.0), 1.11.0 (core 5.9.0), 1.16.0 (core 5.10.1) and 1.20.0 (core 5.12.0), down
to the floor of its window. The other releases of a set stay
documented but disabled, so `EVE_VERSION=1.2.0` fails. A minor does not reliably identify a `@workflow/*`
set, so the entries name exact patches; `eve-versions.mts` records why each one earns
its install. eve moves a session to a fresh run by force-claiming its hook
tokens (`capabilities.hookForceClaim`), which `session-handoff.test.mts` drives
through two compactions. The suites drive the agent through `eve/client`, the
same client a frontend uses, rather than the session wire protocol. This is
especially worth proving for `@workflow/world-local`, because this package wraps
its `createQueueHandler`.

`.work/` holds the per-version scratch builds and is gitignored.
