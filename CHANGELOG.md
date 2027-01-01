# Changelog

## [2.4.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.4.0...workflow-world-v2.4.1) (2027-01-01)


### Fixes

* admit a start Hook whose token's owner has just ended ([#176](https://github.com/evelandhq/workflow-world/issues/176)) ([7e88ed4](https://github.com/evelandhq/workflow-world/commit/7e88ed4bf56cdc8d2969c5040a33abbf8c4fa0b0))

## [2.4.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.3.0...workflow-world-v2.4.0) (2026-12-26)


### Features

* follow the Workflow 5.13 runtime eve 1.28 bundles ([#173](https://github.com/evelandhq/workflow-world/issues/173)) ([06fec20](https://github.com/evelandhq/workflow-world/commit/06fec20c14f59276352c43a8da6a25f99fef4597))


### Fixes

* commit a stream's chunks in id order ([#175](https://github.com/evelandhq/workflow-world/issues/175)) ([2ac83e6](https://github.com/evelandhq/workflow-world/commit/2ac83e6b1238c62ce01f39b864c8601a2e91e22d))

## [2.3.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.2.0...workflow-world-v2.3.0) (2026-12-18)


### Features

* follow the Workflow 5.12 runtime eve 1.20 bundles ([#171](https://github.com/evelandhq/workflow-world/issues/171)) ([f737495](https://github.com/evelandhq/workflow-world/commit/f7374950571a6b793d00a583bc036d584af936b9))

## [2.2.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.1.3...workflow-world-v2.2.0) (2026-12-18)


### Features

* report how long each storage maintenance task ran ([#169](https://github.com/evelandhq/workflow-world/issues/169)) ([cd52155](https://github.com/evelandhq/workflow-world/commit/cd521559c584a5ae79a48f0a99bbee3f3e35b6fe))


### Fixes

* find expired stream chunks from their runs instead of scanning every chunk ([#168](https://github.com/evelandhq/workflow-world/issues/168)) ([55cd13e](https://github.com/evelandhq/workflow-world/commit/55cd13e2a9f76599da666eb68461511f1e66ed1d))

## [2.1.3](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.1.2...workflow-world-v2.1.3) (2026-12-11)


### Fixes

* stop the live event feeds when the process receives SIGTERM ([#166](https://github.com/evelandhq/workflow-world/issues/166)) ([e032f65](https://github.com/evelandhq/workflow-world/commit/e032f65df1bc0e1229b1f81f9d53dbf10b56cb78))

## [2.1.2](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.1.1...workflow-world-v2.1.2) (2026-12-11)


### Fixes

* set a World connection's time zone before the pool hands it out ([#164](https://github.com/evelandhq/workflow-world/issues/164)) ([1f071f3](https://github.com/evelandhq/workflow-world/commit/1f071f36252ca755f8430832eb31426c12bf7e46))

## [2.1.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.1.0...workflow-world-v2.1.1) (2026-12-11)


### Fixes

* run every World connection in UTC and handle dropped connections ([#162](https://github.com/evelandhq/workflow-world/issues/162)) ([8f08527](https://github.com/evelandhq/workflow-world/commit/8f0852743f494bd9870fe982eff3d576f70ee967))

## [2.1.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v2.0.0...workflow-world-v2.1.0) (2026-12-11)


### Features

* follow the Workflow 5.9 runtime eve 1.11 bundles ([#160](https://github.com/evelandhq/workflow-world/issues/160)) ([ade2649](https://github.com/evelandhq/workflow-world/commit/ade2649f704b8334cb1fce86c797df009ef7e530))

## [2.0.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v1.2.0...workflow-world-v2.0.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* the dispatch contract version is 2. A 2.0 World refuses a 1.x dispatcher and a 2.0 dispatcher is refused by a 1.x World, so the dispatcher and every deployment move to 2.0 together; see docs/guides/upgrading-to-2.0.md. runQueueName, runQueueFor and the timer job are gone, and WORKFLOW_DISPATCHER_TIMER_SWEEP_INTERVAL_MS and WORKFLOW_DISPATCHER_QUEUE_GC_INTERVAL_MS are no longer read. No database rebuild is needed.
* packTerminalStreamBlocks, PackTerminalStreamBlocksOptions, PackTerminalStreamBlocksResult and resolveStreamCompaction are no longer exported. The World config option compactStreamSnapshots and the DispatcherConfiguration fields maintenanceMaxStreamsToPack and maintenanceCompactSnapshots are gone, and WORKFLOW_WORLD_STREAM_COMPACTION and WORKFLOW_DISPATCHER_MAINTENANCE_MAX_STREAMS_TO_PACK are no longer read. The maintenance result no longer has a blocks entry. No migration: the compact_after column and its trigger stay in the schema, unread.

### Features

* remove stream snapshot stripping and terminal block repacking ([#155](https://github.com/evelandhq/workflow-world/issues/155)) ([98c0302](https://github.com/evelandhq/workflow-world/commit/98c0302d27ccd56eac3990517941bcfe7876cdc5))
* serialize a run's deliveries in the dispatcher instead of a Graphile queue per run ([#157](https://github.com/evelandhq/workflow-world/issues/157)) ([be06204](https://github.com/evelandhq/workflow-world/commit/be06204f0e5f244cdb1f46fd9d5c92adfd7e5f28))

## [1.2.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v1.1.0...workflow-world-v1.2.0) (2026-11-17)


### Features

* deduplicate hook resumes by resume id (hookResumeDedup) ([#153](https://github.com/evelandhq/workflow-world/issues/153)) ([54cfde2](https://github.com/evelandhq/workflow-world/commit/54cfde2f1a9a170ae2da38ef9700d68949733002))
* push a run's new events to its running orchestrator (events.subscribe) ([#151](https://github.com/evelandhq/workflow-world/issues/151)) ([478327c](https://github.com/evelandhq/workflow-world/commit/478327c0b8ebe2907917985b8acc898b4fcd3382))

## [1.1.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v1.0.1...workflow-world-v1.1.0) (2026-11-17)


### Features

* delete a run's user data when it ends, for runs started with $retention: 0 ([#149](https://github.com/evelandhq/workflow-world/issues/149)) ([11a4da5](https://github.com/evelandhq/workflow-world/commit/11a4da5bd244cf18bbcf2bd3fd29ab3af16e7d82))

## [1.0.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v1.0.0...workflow-world-v1.0.1) (2026-11-16)


### Fixes

* keep a stream reader from holding its whole stream in memory ([#136](https://github.com/evelandhq/workflow-world/issues/136)) ([6865d8f](https://github.com/evelandhq/workflow-world/commit/6865d8fbe86a0a03128309b52ad2e231b69574fb))

## [1.0.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.31.1...workflow-world-v1.0.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* the migrations are replaced by a single baseline that applies only to an empty workflow schema; a database migrated by an earlier version must be recreated. BootRecoveryRun.queueNamespace is a string ('' for none), and reconciliation no longer writes the error text column.
* WORKFLOW_SPEC_VERSION must be unset or 9; any other value fails createWorld. isHookWake, mayBypassRunQueue and wakeFlag are no longer exported, and the dispatcher's fairness has a single per-tenant cap.
* embedded mode is removed (WORKFLOW_WORLD_RUNNER, the runner, port and queueConcurrency options, WORKFLOW_POSTGRES_WORKER_CONCURRENCY and reenqueueTenantRuns), so a deployment needs a running dispatcher, and the flow route refuses requests without the dispatch headers. The EVELAND_PROJECT_ID, EVELAND_DEPLOYMENT_ID, EVELAND_WORKFLOW_RUNNER, EVELAND_WORKFLOW_WORLD_URL, EVELAND_WORKFLOW_WORLD_BOOTSTRAP_URL, EVELAND_SCHEDULER_RUNTIME_SECRET and EVELAND_WORKFLOW_STREAM_COMPACTION aliases are no longer read, and RUNTIME_SECRET_ENV_NAMES is replaced by RUNTIME_SECRET_ENV_NAME. The retention-class backfill exports and the ephemeral retention class are removed.
* WORKFLOW_SEALED_LOG is no longer read. @workflow/world 5.2.0 stopped reading it, so it can no longer put a deployment back on spec 6.

### Features

* create only spec 9 runs and drop the hook-wake bypass ([#137](https://github.com/evelandhq/workflow-world/issues/137)) ([fe12c23](https://github.com/evelandhq/workflow-world/commit/fe12c23c85c576589d38f61965ebeed042e385b3))
* follow the Workflow 5.5 runtime that eve 1.0.0 bundles ([#133](https://github.com/evelandhq/workflow-world/issues/133)) ([6d4ea8d](https://github.com/evelandhq/workflow-world/commit/6d4ea8d949d3a8edac0cb3694691104971ab41cb))
* run every delivery through the dispatcher and read only WORKFLOW_WORLD_* names ([#135](https://github.com/evelandhq/workflow-world/issues/135)) ([2866c10](https://github.com/evelandhq/workflow-world/commit/2866c10651f0a3b99f73ac60f96d63830001bac8))
* start the schema from a single 1.0 baseline migration ([#138](https://github.com/evelandhq/workflow-world/issues/138)) ([4206310](https://github.com/evelandhq/workflow-world/commit/420631052f4ef8c3957900bc1fd73f1d65383d79))


### Documentation

* describe the 1.0 World as it is, without its version history ([#139](https://github.com/evelandhq/workflow-world/issues/139)) ([0de8b12](https://github.com/evelandhq/workflow-world/commit/0de8b126032fe6ab3b22178d83657a5e7a5075c3))

## [0.31.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.31.0...workflow-world-v0.31.1) (2026-11-06)


### Fixes

* recover fence snapshots during concurrent run creation ([#131](https://github.com/evelandhq/workflow-world/issues/131)) ([fff7bdd](https://github.com/evelandhq/workflow-world/commit/fff7bdde6e57684915590c4682bfcf0dc3b5325d))

## [0.31.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.30.0...workflow-world-v0.31.0) (2026-11-06)


### Features

* admit atomic start hooks, which eve 1.0.0-rc.6 needs to start a session ([#129](https://github.com/evelandhq/workflow-world/issues/129)) ([6ae25ca](https://github.com/evelandhq/workflow-world/commit/6ae25ca4aeed3791658e8cbc636c6c456f5684e0))

## [0.30.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.29.0...workflow-world-v0.30.0) (2026-11-05)


### Features

* serve single-orchestrator (spec 9) runs with the in-band writer fence ([#127](https://github.com/evelandhq/workflow-world/issues/127)) ([90714f0](https://github.com/evelandhq/workflow-world/commit/90714f0d54ce059728fef86992fceadfe54907dc))

## [0.29.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.28.0...workflow-world-v0.29.0) (2026-11-05)


### Features

* follow eve 1.0.0-rc.5's Workflow 5.4 runtime ([#125](https://github.com/evelandhq/workflow-world/issues/125)) ([81443a6](https://github.com/evelandhq/workflow-world/commit/81443a6957ba56d12d26aba492038083f06938d0))

## [0.28.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.27.0...workflow-world-v0.28.0) (2026-10-27)


### Features

* follow eve 0.83's [@workflow](https://github.com/workflow) 5.2 patch set ([#123](https://github.com/evelandhq/workflow-world/issues/123)) ([2d72055](https://github.com/evelandhq/workflow-world/commit/2d720555f21719ec2687fbdb305d4be5913ea877))

## [0.27.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.26.1...workflow-world-v0.27.0) (2026-10-21)


### Features

* support hook force-claim and declare World spec 8 for eve 0.81 session handoff ([#120](https://github.com/evelandhq/workflow-world/issues/120)) ([4c36bfe](https://github.com/evelandhq/workflow-world/commit/4c36bfea5a773564024abe85ee5f6a11685f2939))

## [0.26.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.26.0...workflow-world-v0.26.1) (2026-10-16)


### Fixes

* let a hook wake past a held run queue, so a cancel stops a running tool ([#114](https://github.com/evelandhq/workflow-world/issues/114)) ([c46f756](https://github.com/evelandhq/workflow-world/commit/c46f7569e7fe44f5ef637b13ee3f3cff872e8369))

## [0.26.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.25.0...workflow-world-v0.26.0) (2026-10-16)


### Features

* hold delayed deliveries off their run queue until they are due ([#117](https://github.com/evelandhq/workflow-world/issues/117)) ([7575b5d](https://github.com/evelandhq/workflow-world/commit/7575b5d1715390f27c7dd5b88f8b8bf6fc66222f)), closes [#115](https://github.com/evelandhq/workflow-world/issues/115)

## [0.25.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.24.0...workflow-world-v0.25.0) (2026-10-14)


### Features

* declare deploymentAffinity so eve keeps sessions on their own deployment ([#113](https://github.com/evelandhq/workflow-world/issues/113)) ([48b3c9e](https://github.com/evelandhq/workflow-world/commit/48b3c9e22519218fa6771b95a253268a58f904f4))
* follow eve 0.75.1's stable [@workflow](https://github.com/workflow) 5.2 family ([#110](https://github.com/evelandhq/workflow-world/issues/110)) ([dd7b54c](https://github.com/evelandhq/workflow-world/commit/dd7b54c2fdd1db68275daa54f641f480c12703e8))

## [0.24.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.23.0...workflow-world-v0.24.0) (2026-10-07)


### Features

* follow eve 0.72's stable [@workflow](https://github.com/workflow) 5.0.1 set ([#108](https://github.com/evelandhq/workflow-world/issues/108)) ([15bc78b](https://github.com/evelandhq/workflow-world/commit/15bc78b5b9fbb42936a274988d005eef747dbcd4)), closes [#107](https://github.com/evelandhq/workflow-world/issues/107)

## [0.23.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.22.0...workflow-world-v0.23.0) (2026-09-26)


### Features

* release the eve 0.67 pin as 0.23.0 ([6a68aa4](https://github.com/evelandhq/workflow-world/commit/6a68aa47fe9fe2f98b5d8601b4bf4edec5a948d8))

## [0.22.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.21.0...workflow-world-v0.22.0) (2026-09-23)


### Features

* follow eve 0.64's [@workflow](https://github.com/workflow) set in the gapped {0.62.x, 0.64.x} window ([#103](https://github.com/evelandhq/workflow-world/issues/103)) ([ed59e23](https://github.com/evelandhq/workflow-world/commit/ed59e2373bee3db7b69bae00e04333b9979de52c))

## [0.21.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.20.1...workflow-world-v0.21.0) (2026-09-20)


### Features

* dispatch to executors that are always running, behind a URL ([#102](https://github.com/evelandhq/workflow-world/issues/102)) ([4b7d57b](https://github.com/evelandhq/workflow-world/commit/4b7d57bfa943e3bf2152c22065c36dfccfe8e6d8))


### Fixes

* commit a run and its run_created event in one transaction ([#100](https://github.com/evelandhq/workflow-world/issues/100)) ([0b1fd00](https://github.com/evelandhq/workflow-world/commit/0b1fd00a80fa1db56b7e65c14c2944ca3b515bac))

## [0.20.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.20.0...workflow-world-v0.20.1) (2026-09-20)


### Fixes

* address a cross-deployment start to its target deployment ([#98](https://github.com/evelandhq/workflow-world/issues/98)) ([859766e](https://github.com/evelandhq/workflow-world/commit/859766eba91b8e8527914d19bf7be2c2c9572570))

## [0.20.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.19.1...workflow-world-v0.20.0) (2026-09-19)


### Features

* verify against the eve 0.58/0.62 window and accept a status array in runs.list ([#94](https://github.com/evelandhq/workflow-world/issues/94)) ([5ad79e4](https://github.com/evelandhq/workflow-world/commit/5ad79e4ea418219b597ced94ad35dca0a47d6997))


### Fixes

* deliver over Node's core HTTP client so the dispatch timeout is the only deadline ([#93](https://github.com/evelandhq/workflow-world/issues/93)) ([24b9bcf](https://github.com/evelandhq/workflow-world/commit/24b9bcf1bbbd043c2b15896bb94ceb917c1a5cfb))

## [0.19.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.19.0...workflow-world-v0.19.1) (2026-09-17)


### Fixes

* **dispatcher:** recover a hook-holding run that is parked on a sleep timer ([#90](https://github.com/evelandhq/workflow-world/issues/90)) ([8044dc0](https://github.com/evelandhq/workflow-world/commit/8044dc08046c8db4d66958fc6fa49b1d73cb8c47))

## [0.19.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.18.0...workflow-world-v0.19.0) (2026-09-15)


### Features

* verify against the eve 0.54/0.55 window ([#87](https://github.com/evelandhq/workflow-world/issues/87)) ([f61cd8e](https://github.com/evelandhq/workflow-world/commit/f61cd8e5e3299bb55adc43e5cb817bb41f56f8cf))


### Fixes

* pin eve exactly for the drift check ([#85](https://github.com/evelandhq/workflow-world/issues/85)) ([31733db](https://github.com/evelandhq/workflow-world/commit/31733dbaa33e1796bfab87ec5dc684ff29853afe))

## [0.18.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.17.0...workflow-world-v0.18.0) (2026-09-13)


### Features

* declare the sealed-log spec version (7) via mintedSpecVersion() ([#83](https://github.com/evelandhq/workflow-world/issues/83)) ([408d42f](https://github.com/evelandhq/workflow-world/commit/408d42fe260857f14bde862532eddddf80eca242))

## [0.17.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.16.0...workflow-world-v0.17.0) (2026-09-12)


### Features

* verify against the eve 0.52/0.53/0.54 window ([#81](https://github.com/evelandhq/workflow-world/issues/81)) ([90a8b07](https://github.com/evelandhq/workflow-world/commit/90a8b0730053d761b3cc8f570f72ea50963740c6))

## [0.16.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.15.2...workflow-world-v0.16.0) (2026-09-11)


### Features

* **streams:** drop read-side snapshot rehydration and checkpoints ([#79](https://github.com/evelandhq/workflow-world/issues/79)) ([8783fd0](https://github.com/evelandhq/workflow-world/commit/8783fd07b7d3ea24bf7354fab832caa63f890463))

## [0.15.2](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.15.1...workflow-world-v0.15.2) (2026-09-09)


### Fixes

* break the boot-recovery cold-start cascade ([#74](https://github.com/evelandhq/workflow-world/issues/74)) ([bf5a3ee](https://github.com/evelandhq/workflow-world/commit/bf5a3ee4209cc0de206b0646e2ab8fc7db9440be))
* **dispatcher:** reclaim a dead dispatcher's ownership lock in seconds and wait for it instead of crash-looping ([#73](https://github.com/evelandhq/workflow-world/issues/73)) ([a2f4f10](https://github.com/evelandhq/workflow-world/commit/a2f4f10697db083a3f70a9e9436104f5b9e39085))

## [0.15.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.15.0...workflow-world-v0.15.1) (2026-09-09)


### Fixes

* **dispatcher:** dead-letter a run whose executor keeps failing and stop redelivering to quarantined runs ([#72](https://github.com/evelandhq/workflow-world/issues/72)) ([7b31382](https://github.com/evelandhq/workflow-world/commit/7b31382235e187626bab904485a84750dad3ed75))
* **storage:** index hook tokens by md5 so model-issued call ids of any length can register ([#70](https://github.com/evelandhq/workflow-world/issues/70)) ([a10e36a](https://github.com/evelandhq/workflow-world/commit/a10e36a0d674f8e5101f16cc6e28ad68d65b66a4))

## [0.15.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.14.0...workflow-world-v0.15.0) (2026-09-05)


### Features

* resolve a run's dead letters when it reaches a terminal status ([#67](https://github.com/evelandhq/workflow-world/issues/67)) ([b911524](https://github.com/evelandhq/workflow-world/commit/b911524397bab423c3ec1ae1dfd5d437a01a5316))

## [0.14.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.13.1...workflow-world-v0.14.0) (2026-08-31)


### Features

* expose seams for host-driven run reconciliation and filtered boot recovery ([#58](https://github.com/evelandhq/workflow-world/issues/58)) ([87a9771](https://github.com/evelandhq/workflow-world/commit/87a97719bb1f4bd604362d93ba0b77bcb3fa7848)), closes [#57](https://github.com/evelandhq/workflow-world/issues/57)

## [0.13.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.13.0...workflow-world-v0.13.1) (2026-08-22)


### Fixes

* keep workflow.run_quarantines for Releases baked with &lt;= 0.12.0 ([#49](https://github.com/evelandhq/workflow-world/issues/49)) ([5ae2fe9](https://github.com/evelandhq/workflow-world/commit/5ae2fe9eb723d09b0c7014fc7c7c98e67a9e9d13))

## [0.13.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.12.0...workflow-world-v0.13.0) (2026-08-22)


### ⚠ BREAKING CHANGES

* `readLatestCutoverProof`/`recordCutoverProof`, `countClaimableUnscopedFlowJobs`/`migrateUnscopedRunJobs`/`readFlowJobRun`, the `quarantine*` exports, `DispatcherServiceOptions.startPaused`, `DispatcherService.resume()` and the `ready_paused` lifecycle phase are removed; `workflow.cutover_proofs` and `workflow.run_quarantines` are dropped on migration.

### Refactoring

* remove the completed cutover machinery ([#47](https://github.com/evelandhq/workflow-world/issues/47)) ([2cb0839](https://github.com/evelandhq/workflow-world/commit/2cb083960d93d3b938dcea7f3d267347712ab651))

## [0.12.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.11.0...workflow-world-v0.12.0) (2026-08-19)


### Features

* decouple dispatcher concurrency from the pool size ([#41](https://github.com/evelandhq/workflow-world/issues/41)) ([cfa2115](https://github.com/evelandhq/workflow-world/commit/cfa211506fcde07631e9efe351d721323583bce3))

## [0.11.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.10.1...workflow-world-v0.11.0) (2026-08-18)


### Features

* bind activation to the dispatcher instance and persist a World-visible cutover proof ([#39](https://github.com/evelandhq/workflow-world/issues/39)) ([b064c2b](https://github.com/evelandhq/workflow-world/commit/b064c2b2abdabfd283b4c15341bd2aacb6a6408c))

## [0.10.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.10.0...workflow-world-v0.10.1) (2026-08-18)


### Fixes

* compare against the exact per-run queue, never a wfrun: prefix ([#37](https://github.com/evelandhq/workflow-world/issues/37)) ([b06f1cb](https://github.com/evelandhq/workflow-world/commit/b06f1cbd7de68a4c4dc926119ee11e4ef21abe41))

## [0.10.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.9.0...workflow-world-v0.10.0) (2026-08-18)


### Features

* recover-paused lifecycle, durable run quarantine, and in-place early-external job migration ([#35](https://github.com/evelandhq/workflow-world/issues/35)) ([a4966bc](https://github.com/evelandhq/workflow-world/commit/a4966bce5d77af395295d5bf2cff4189e31d4427))

## [0.9.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.8.1...workflow-world-v0.9.0) (2026-08-17)


### Features

* enforce graph-safe scheduled retention ([#32](https://github.com/evelandhq/workflow-world/issues/32)) ([d377e83](https://github.com/evelandhq/workflow-world/commit/d377e831c46e5a3288c60425b15112ec439a9f32))

## [0.8.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.8.0...workflow-world-v0.8.1) (2026-08-17)


### Fixes

* recover stranded dispatcher queue locks ([a56624f](https://github.com/evelandhq/workflow-world/commit/a56624f1833153d4407d8074568c06f9a84450ec))

## [0.8.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.7.1...workflow-world-v0.8.0) (2026-08-17)


### Features

* propagate workflow retention classes ([0819cb2](https://github.com/evelandhq/workflow-world/commit/0819cb2aabd25adfd8b500354a5aa8ca329417b3))

## [0.7.1](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.7.0...workflow-world-v0.7.1) (2026-08-17)


### Fixes

* quarantine unresolved dispatch dead letters ([#26](https://github.com/evelandhq/workflow-world/issues/26)) ([d2e1007](https://github.com/evelandhq/workflow-world/commit/d2e1007864ee02c9602ebe43df86cf0f6874e918))

## [0.7.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.6.0...workflow-world-v0.7.0) (2026-08-17)


### Features

* add bounded stream storage v2 ([527b60f](https://github.com/evelandhq/workflow-world/commit/527b60f77c750b99263fb88f0d90a6cfc53079d5))


### Fixes

* align world-postgres beta.34 behavior ([013e6c0](https://github.com/evelandhq/workflow-world/commit/013e6c04adea2151ac5368843e62b05cfb28ad23))

## [0.6.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.5.0...workflow-world-v0.6.0) (2026-08-15)


### Features

* support workflow spec v6 ([#20](https://github.com/evelandhq/workflow-world/issues/20)) ([8e6de90](https://github.com/evelandhq/workflow-world/commit/8e6de909566af11441b9453fd79dfb14ae6cdbec))

## [0.5.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.4.0...workflow-world-v0.5.0) (2026-08-14)


### Features

* add bounded workflow stream retention ([#17](https://github.com/evelandhq/workflow-world/issues/17)) ([ca62033](https://github.com/evelandhq/workflow-world/commit/ca62033fde4b404cc24112ffe2fdfbcf5d579558))

## [0.4.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.3.0...workflow-world-v0.4.0) (2026-08-09)


### ⚠ BREAKING CHANGES

* runs created before this version have no recorded queue namespace, and boot recovery can only fall back to the default prefix for them — which a namespaced deployment refuses with 400 "Unhandled queue". Drain or cancel active runs before upgrading. The dispatcher logs every run it recovers without a recorded namespace so an incomplete drain is visible rather than silent.

### Fixes

* keep the queue namespace when the dispatcher rebuilds a recovered run ([#13](https://github.com/evelandhq/workflow-world/issues/13)) ([79e2a1c](https://github.com/evelandhq/workflow-world/commit/79e2a1c948a16393e92cc4b6b1fc54785d4f28c5))

## [0.3.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.2.0...workflow-world-v0.3.0) (2026-08-09)


### ⚠ BREAKING CHANGES

* `@workflow/world`, `@workflow/world-local` and `@workflow/errors` move to the set eve 0.31.2+ installs. This is a pairing that eve validates at runtime, so a consumer cannot stay on the beta.24 set and take this release. `events.listByCorrelationId` additionally requires `runId` and now returns only the requested run's events, which is observable where a hook is created under one run and received under another.

### Features

* track eve 0.31 and the [@workflow](https://github.com/workflow) pins it installs ([#12](https://github.com/evelandhq/workflow-world/issues/12)) ([903b071](https://github.com/evelandhq/workflow-world/commit/903b071fe6d88b5213c9b943e091e4eba79aaaad))


### Fixes

* report the version the dispatcher actually ships ([#9](https://github.com/evelandhq/workflow-world/issues/9)) ([87fd53d](https://github.com/evelandhq/workflow-world/commit/87fd53d3cf329a83d64d129c176cd85efb99f738))

## [0.2.0](https://github.com/evelandhq/workflow-world/compare/workflow-world-v0.1.0...workflow-world-v0.2.0) (2026-08-06)


### Features

* track eve 0.30 and the [@workflow](https://github.com/workflow) pins it installs ([#6](https://github.com/evelandhq/workflow-world/issues/6)) ([bd134c4](https://github.com/evelandhq/workflow-world/commit/bd134c48f66043cc5e85e70282eb346aa8d5fca2))
