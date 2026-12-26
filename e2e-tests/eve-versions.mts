/**
 * Exact releases this World is verified against. The `@workflow/*` set an eve
 * release bundles, not npm's `latest`, is what decides whether an entry earns
 * its install.
 *
 * eve bundles the Workflow runtime rather than installing it, and records the
 * set in `dist/vendor/sbom.cdx.json` (before 1.22, in
 * `dist/src/compiled/.vendor-stamp.json`). The pins here follow the set of the
 * eve Eveland verifies, 1.28.0 (the Workflow 5.13 runtime). The older entries
 * prove every earlier set Eveland still hosts drives this World, down to
 * 1.0.0, the floor of its window:
 *
 * | package                 | 1.0.0 | 1.1.0 | 1.2.0–1.4.0 | 1.5.0–1.7.0 | 1.8.0–1.11.0 | 1.12.0–1.16.0 | 1.17.0–1.21.0 | 1.22.0–1.28.0 |
 * | ----------------------- | ----- | ----- | ----------- | ----------- | ------------ | ------------- | ------------- | ------------- |
 * | `@workflow/core`        | 5.5.0 | 5.6.1 | 5.7.0       | 5.8.0       | 5.9.0        | 5.10.1        | 5.12.0        | 5.13.2        |
 * | `@workflow/world`       | 5.2.0 | 5.2.2 | 5.3.0       | 5.4.0       | 5.4.2        | 5.4.5         | 5.5.1         | 5.5.3         |
 * | `@workflow/world-local` | 5.3.0 | 5.4.1 | 5.5.0       | 5.6.0       | 5.6.2        | 5.6.6         | 5.7.1         | 5.7.3         |
 * | `@workflow/errors`      | 5.1.1 | 5.1.3 | 5.1.4       | 5.2.0       | 5.2.2        | 5.2.5         | 5.3.1         | 5.3.3         |
 * | `@workflow/utils`       | 5.1.0 |       |             |             |              |               |               | 5.2.2         |
 *
 * The stamps of 1.1.0 to 1.21.0 do not list `@workflow/utils`; there the pin
 * followed what eve's own `@workflow/core` requires. One release per set is
 * enabled; the rest of a set's releases stay documented and disabled.
 *
 * eve 1.0 creates spec 9 (single-orchestrator) runs (`WORKFLOW_SPEC_VERSION=9`)
 * on a World that declares `capabilities.inBandFence`. It moves a session to a
 * fresh run by force-claiming the session's hook tokens
 * (`capabilities.hookForceClaim`, `session-handoff.test.mts`), reads
 * `capabilities.deploymentAffinity`, and starts every session with an atomic
 * start Hook on the session's channel address (`capabilities.atomicStartHook`),
 * refusing to start one on a World that does not declare it.
 *
 * Exact patches matter because Workflow pins can move within a line. Each
 * enabled entry costs an npm install plus a full `eve build`. Local runs cover
 * all enabled entries; CI supplies EVE_VERSION so each matrix job covers only
 * the release named in its label.
 */
export type EveVersion = {
  version: string;
  /** Set false to keep the entry documented without paying for it on every run. */
  enabled: boolean;
};

export const EVE_VERSIONS: readonly EveVersion[] = [
  { version: "1.0.0", enabled: true },
  { version: "1.1.0", enabled: true },
  { version: "1.2.0", enabled: false },
  { version: "1.3.0", enabled: true },
  { version: "1.7.0", enabled: true },
  { version: "1.11.0", enabled: true },
  { version: "1.12.0", enabled: false },
  { version: "1.16.0", enabled: true },
  { version: "1.17.0", enabled: false },
  { version: "1.20.0", enabled: true },
  { version: "1.21.0", enabled: false },
  { version: "1.22.0", enabled: false },
  { version: "1.28.0", enabled: true },
];

const eveVersionUnderTest = process.env.EVE_VERSION;

export const ENABLED_EVE_VERSIONS = EVE_VERSIONS.filter(
  (entry) => entry.enabled && (!eveVersionUnderTest || entry.version === eveVersionUnderTest),
);

if (eveVersionUnderTest && ENABLED_EVE_VERSIONS.length === 0) {
  throw new Error(`EVE_VERSION "${eveVersionUnderTest}" is not enabled`);
}
