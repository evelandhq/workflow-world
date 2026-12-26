/**
 * Has a newer eve started installing a different `@workflow/*` set than we pin?
 *
 * `src/eve-pin-contract.test.ts` holds the pins against the eve that is
 * *installed*, so it can only ever notice a mismatch someone already created by
 * bumping the devDependency. This is the other direction: it asks the registry
 * whether any eve released since our pin would force that bump, and stays quiet
 * when the answer is no.
 *
 * Quiet is the point. eve ships often and almost none of it reaches this
 * package, which pins the Workflow set its verified eve release bundles. A
 * check that fired on every eve release would be noise nobody reads; this one
 * fires only when a release moves the set.
 *
 * Workflow pins can move within an eve line, which is why this reports an exact
 * version rather than a line and never infers a set from a minor.
 *
 *   node scripts/eve-pin-drift.mjs
 *
 * Exit 0 means nothing to do. Exit 1 means a newer eve moved the set, and the
 * report names which packages and from which version. Exit 2 is the check
 * itself failing (network, malformed registry data) — distinguished from drift
 * so a flaky fetch cannot be mistaken for a finding.
 *
 * ## Why the registry and not Eveland's compatibility policy
 *
 * The authority on what may actually be deployed is
 * `packages/core/src/eve-compatibility.ts` in the Eveland repository. This
 * check reads the registry instead, so it depends on nothing but npm.
 *
 * The registry is the weaker but sufficient signal. Eveland's window only ever
 * verifies versions that already exist on npm, so a `@workflow/*` move always
 * shows up here first. Reporting it early is the useful direction to be wrong
 * in: the finding is "a future window will need this", not "the window has
 * moved", and the report says so rather than pretending to know.
 */

import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";

const REGISTRY_URL = "https://registry.npmjs.org/eve";

/** Exit codes, named so the workflow can tell drift from breakage. */
const CLEAN = 0;
const DRIFT = 1;
const BROKEN = 2;

function fail(message) {
  console.error(`eve-pin-drift: ${message}`);
  process.exit(BROKEN);
}

/**
 * The `@workflow/*` pins a manifest declares.
 *
 * Deliberately identical to `versionsFrom` in `src/eve-pin-contract.test.ts`,
 * including first-declaration-wins: eve puts the real pins in one section and a
 * looser peer range for the same package must not overwrite them. If the two
 * ever disagree, this check and the test would report different worlds.
 */
function workflowPinsFrom(manifest) {
  const merged = {};
  for (const field of ["dependencies", "devDependencies", "peerDependencies"]) {
    const section = manifest?.[field];
    if (!section || typeof section !== "object") continue;
    for (const [name, range] of Object.entries(section)) {
      if (name.startsWith("@workflow/") && !(name in merged)) merged[name] = range;
    }
  }
  return merged;
}

/**
 * An exact release: stable, or a numbered release candidate. Eveland verifies
 * eve 1.0 release candidates, so an rc is a version the platform can pin; other
 * prereleases (betas, canaries) are not.
 */
const EXACT_VERSION = /^(\d+)\.(\d+)\.(\d+)(?:-rc\.(\d+))?$/;

function isExact(version) {
  return EXACT_VERSION.test(version);
}

/** Semver order for exact versions: a release candidate sorts before its release. */
function compareVersions(a, b) {
  const [, ...aParts] = EXACT_VERSION.exec(a);
  const [, ...bParts] = EXACT_VERSION.exec(b);
  for (let index = 0; index < 3; index += 1) {
    const delta = Number(aParts[index]) - Number(bParts[index]);
    if (delta !== 0) return delta;
  }
  const aRc = aParts[3] === undefined ? Infinity : Number(aParts[3]);
  const bRc = bParts[3] === undefined ? Infinity : Number(bParts[3]);
  return aRc === bRc ? 0 : aRc < bRc ? -1 : 1;
}

/**
 * The `@workflow/*` versions an eve tarball bundles. eve vendors the Workflow
 * runtime since 1.0 and does not declare it as a dependency, so the set is read
 * from eve's own record inside the tarball: the CycloneDX SBOM in
 * `dist/vendor/sbom.cdx.json` since 1.22, `dist/src/compiled/.vendor-stamp.json`
 * before. Returns an empty set for a tarball with neither (every release
 * before 1.0).
 */
async function bundledWorkflowPins(manifest) {
  const tarballUrl = manifest?.dist?.tarball;
  if (!tarballUrl) fail(`eve ${manifest?.version} has no tarball URL`);
  const response = await fetch(tarballUrl).catch((error) =>
    fail(`tarball request failed: ${error.message}`),
  );
  if (!response.ok) fail(`tarball returned ${response.status} ${response.statusText}`);
  const archive = gunzipSync(Buffer.from(await response.arrayBuffer()));
  const sbom = readTarEntry(archive, "package/dist/vendor/sbom.cdx.json");
  if (sbom !== undefined) return workflowPinsFromSbom(sbom, manifest.version);
  const stamp = readTarEntry(archive, "package/dist/src/compiled/.vendor-stamp.json");
  if (stamp === undefined) return {};
  let moduleVersions;
  try {
    moduleVersions = JSON.parse(stamp.toString("utf8")).moduleVersions;
  } catch (error) {
    fail(`eve ${manifest.version} has a malformed vendor stamp: ${error.message}`);
  }
  return Object.fromEntries(
    Object.entries(moduleVersions ?? {}).filter(([name]) => name.startsWith("@workflow/")),
  );
}

/**
 * The SBOM also lists packages only a vendored dependency brings in, so it can
 * name one package at several versions (`@workflow/serde`). Such a package has
 * no single bundled version and is left out.
 */
function workflowPinsFromSbom(sbom, eveVersion) {
  const versions = new Map();
  try {
    for (const { name, version } of JSON.parse(sbom.toString("utf8")).components) {
      if (!name.startsWith("@workflow/")) continue;
      versions.set(name, (versions.get(name) ?? new Set()).add(version));
    }
  } catch (error) {
    fail(`eve ${eveVersion} has a malformed SBOM: ${error.message}`);
  }
  if (versions.size === 0) fail(`eve ${eveVersion} lists no @workflow/* package in its SBOM`);
  return Object.fromEntries(
    [...versions]
      .filter(([, found]) => found.size === 1)
      .map(([name, [version]]) => [name, version]),
  );
}

/** One file out of an uncompressed ustar archive, or undefined if absent. */
function readTarEntry(archive, wanted) {
  let offset = 0;
  while (offset + 512 <= archive.length) {
    const header = archive.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) return undefined;
    const field = (start, length) => {
      const raw = header.subarray(start, start + length);
      const end = raw.indexOf(0);
      return raw.subarray(0, end === -1 ? raw.length : end).toString("utf8");
    };
    const prefix = field(345, 155);
    const name = prefix ? `${prefix}/${field(0, 100)}` : field(0, 100);
    const size = Number.parseInt(field(124, 12).trim() || "0", 8);
    const body = offset + 512;
    if (name === wanted) return archive.subarray(body, body + size);
    offset = body + Math.ceil(size / 512) * 512;
  }
  return undefined;
}

/** The `@workflow/*` set one eve release installs or bundles. */
async function eveWorkflowPins(manifest) {
  const declared = workflowPinsFrom(manifest);
  if (Object.keys(declared).length > 0) return declared;
  return await bundledWorkflowPins(manifest);
}

/**
 * What moved between the eve we pin and a newer one, restricted to packages we
 * actually depend on.
 *
 * The comparison is against the *pinned eve's* set rather than against our own
 * declared versions, and that distinction is what keeps the check quiet. Our
 * manifest also carries `@workflow/world-testing`, which eve has never installed
 * — it is the conformance harness, and `src/eve-pin-contract.test.ts` exempts it
 * by name. Comparing absolutely would read that permanent, intended difference
 * as a finding on every single run, which is how a check earns its way into
 * being ignored. Asking "did anything *move*" instead makes the exemption
 * irrelevant here, so there is no second copy of the allowlist to keep in step.
 *
 * A package the pinned eve installs and a newer one does not is drift too: it
 * means a new exemption is needed, or the dependency is stranded.
 */
function diffAgainstBase(ourPins, basePins, newPins) {
  const moved = [];
  const dropped = [];
  for (const name of Object.keys(ourPins)) {
    const base = basePins[name];
    if (base === undefined) continue; // never eve's to pin; see above
    const next = newPins[name];
    if (next === undefined) {
      dropped.push(name);
    } else if (next !== base) {
      moved.push({ name, ours: base, theirs: next });
    }
  }
  return { moved, dropped };
}

let ourManifest;
try {
  ourManifest = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
} catch (error) {
  fail(`cannot read this package's manifest: ${error.message}`);
}

const ourPins = workflowPinsFrom(ourManifest);
const ourEve = ourManifest.devDependencies?.eve;

if (!ourEve) fail("this package does not declare an `eve` devDependency");
if (!isExact(ourEve)) fail(`the pinned eve is not an exact release: ${ourEve}`);
if (Object.keys(ourPins).length === 0) fail("this package declares no @workflow/* dependencies");

/**
 * The full packument, not the abbreviated one: eve before 1.0 declares
 * `@workflow/*` in `devDependencies`, which the `install-v1` document omits
 * entirely, and the full document is also where each version's tarball URL is
 * read from for eve 1.0's vendor stamp. Asking for the abbreviated form would
 * silently produce an empty set for every version and report a clean run
 * forever.
 */
const response = await fetch(REGISTRY_URL, { headers: { accept: "application/json" } }).catch(
  (error) => fail(`registry request failed: ${error.message}`),
);
if (!response.ok) fail(`registry returned ${response.status} ${response.statusText}`);

const packument = await response
  .json()
  .catch((error) => fail(`malformed packument: ${error.message}`));
const allVersions = Object.keys(packument?.versions ?? {});
if (allVersions.length === 0) fail("packument carried no versions");

/**
 * The pinned eve has to still be on the registry for the comparison to have a
 * baseline. If it were ever unpublished, silently falling back to an empty set
 * would make every package look "dropped" — loud, and about the wrong thing.
 */
const baseManifest = packument.versions[ourEve];
if (!baseManifest) fail(`the pinned eve ${ourEve} is not on the registry`);
const basePins = await eveWorkflowPins(baseManifest);
if (Object.keys(basePins).length === 0) {
  fail(`eve ${ourEve} names no @workflow/* packages; the comparison would be vacuous`);
}

const newer = allVersions
  .filter(isExact)
  .filter((version) => compareVersions(version, ourEve) > 0)
  .sort(compareVersions);

if (newer.length === 0) {
  console.log(`eve-pin-drift: nothing newer than the pinned eve ${ourEve}. Nothing to do.`);
  process.exit(CLEAN);
}

/**
 * Report the *earliest* newer release that moved the set, not the newest one.
 * The earliest is the actionable fact — it is the version a future compatibility
 * window would start at, and every release after it carries the same set until
 * something moves again.
 */
let firstMoved;
for (const version of newer) {
  const { moved, dropped } = diffAgainstBase(
    ourPins,
    basePins,
    await eveWorkflowPins(packument.versions[version]),
  );
  if (moved.length > 0 || dropped.length > 0) {
    firstMoved = { version, moved, dropped };
    break;
  }
}

const newest = newer.at(-1);

if (!firstMoved) {
  console.log(
    `eve-pin-drift: eve is at ${newest}; we pin ${ourEve}. ` +
      `All ${newer.length} newer release(s) install the same @workflow/* set we do. Nothing to do.`,
  );
  process.exit(CLEAN);
}

const lines = [
  `eve ${firstMoved.version} is the first release since our pinned ${ourEve} to install a`,
  `different \`@workflow/*\` set. eve's newest is ${newest}.`,
  "",
];

if (firstMoved.moved.length > 0) {
  lines.push("Moved:", "");
  lines.push("| package | ours | eve |", "| --- | --- | --- |");
  for (const { name, ours, theirs } of firstMoved.moved) {
    lines.push(`| \`${name}\` | ${ours} | **${theirs}** |`);
  }
  lines.push("");
}

if (firstMoved.dropped.length > 0) {
  lines.push(
    "No longer installed by eve (needs an exemption in `src/eve-pin-contract.test.ts`,",
    "or the dependency is stranded):",
    "",
    ...firstMoved.dropped.map((name) => `- \`${name}\``),
    "",
  );
}

lines.push(
  "This is a heads-up, not a deadline. Nothing here can be deployed until Eveland's",
  "`packages/core/src/eve-compatibility.ts` verifies a version on that line — check it",
  "before bumping, and pin the version *it* verifies rather than npm's `latest`.",
  "",
  "When it is time: bump the `eve` devDependency, run `pnpm install`, and let",
  "`src/eve-pin-contract.test.ts` name the packages that have to move with it.",
  "Confirm `specVersion` remains compatible — eve compiles the runtime's accepted",
  "range into each release. Then run `pnpm run test:e2e`, which is the only thing",
  "here that loads a real eve.",
);

console.log(lines.join("\n"));
process.exit(DRIFT);
