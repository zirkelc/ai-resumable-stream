# Changelog

## [3.5.0](https://github.com/zirkelc/ai-resumable-stream/compare/v3.4.0...v3.5.0) (2026-11-30)


### Features

* accept the Bun Redis client in the Redis adapter ([#31](https://github.com/zirkelc/ai-resumable-stream/issues/31)) ([d9c9156](https://github.com/zirkelc/ai-resumable-stream/commit/d9c9156d287231313db49dbdb61d086afad46cae))

## [3.4.0](https://github.com/zirkelc/ai-resumable-stream/compare/v3.3.0...v3.4.0) (2026-11-11)


### Features

* detect dead Redis producers and bound resumes and Redis calls ([#27](https://github.com/zirkelc/ai-resumable-stream/issues/27)) ([6c0d887](https://github.com/zirkelc/ai-resumable-stream/commit/6c0d8870b0c6d621cbdc80f3998e02a5710d4319))
* name CommandTimeoutError TimeoutError and add the heartbeatMs option ([#29](https://github.com/zirkelc/ai-resumable-stream/issues/29)) ([baddca7](https://github.com/zirkelc/ai-resumable-stream/commit/baddca7a632bd6d91f21f51f2648a75c2cdeee73))

## [3.3.0](https://github.com/zirkelc/ai-resumable-stream/compare/v3.2.1...v3.3.0) (2026-11-11)


### Features

* replace resumable-stream with a runtime that cannot crash the process ([#24](https://github.com/zirkelc/ai-resumable-stream/issues/24)) ([731eb1b](https://github.com/zirkelc/ai-resumable-stream/commit/731eb1b18dc639e6ded552510639a2de8419c985))

## [3.2.1](https://github.com/zirkelc/ai-resumable-stream/compare/v3.2.0...v3.2.1) (2026-10-15)


### Bug Fixes

* end the stream cleanly when the source errors ([#22](https://github.com/zirkelc/ai-resumable-stream/issues/22)) ([eee7ea9](https://github.com/zirkelc/ai-resumable-stream/commit/eee7ea9a093ff5732e7c204129f8524225de1ede))

## [3.2.0](https://github.com/zirkelc/ai-resumable-stream/compare/v3.1.0...v3.2.0) (2026-09-21)


### Features

* let a stop drain the source so onFinish reports isAborted ([#19](https://github.com/zirkelc/ai-resumable-stream/issues/19)) ([7afb9f6](https://github.com/zirkelc/ai-resumable-stream/commit/7afb9f61d48f02fdfa86f7a9b841a3fb0371aad6))

## [3.1.0](https://github.com/zirkelc/ai-resumable-stream/compare/v3.0.0...v3.1.0) (2026-09-18)


### Features

* stop and resume a single generation of a stream ([#17](https://github.com/zirkelc/ai-resumable-stream/issues/17)) ([51e460e](https://github.com/zirkelc/ai-resumable-stream/commit/51e460ebf5b068de94ab103a917b38a5e3924217))

## [3.0.0](https://github.com/zirkelc/ai-resumable-stream/compare/v2.0.0...v3.0.0) (2026-09-17)


### ⚠ BREAKING CHANGES

* `createResumableUIMessageStream` takes an adapter rather than Redis clients, and returns `startStream`, `resumeStream` and `stopStream` that each take a stream id, rather than being bound to one stream. The `convert-*` helpers are gone.

### Features

* make streams provider agnostic with pluggable store adapters ([#15](https://github.com/zirkelc/ai-resumable-stream/issues/15)) ([e6eb61b](https://github.com/zirkelc/ai-resumable-stream/commit/e6eb61b88c7973e31fe20aa902d02864afb202bf))

## [2.0.0](https://github.com/zirkelc/ai-resumable-stream/compare/v1.4.0...v2.0.0) (2026-07-14)


### ⚠ BREAKING CHANGES

* requires AI SDK v7. Use ai-resumable-stream@1.x for AI SDK v6.

### Features

* support AI SDK v7 and redis v6 ([a90ea65](https://github.com/zirkelc/ai-resumable-stream/commit/a90ea65fa628506336a98e5928478efb3bb4584d))

## [1.4.0](https://github.com/zirkelc/ai-resumable-stream/compare/v1.3.0...v1.4.0) (2026-04-11)


### Features

* add keepAlive option to defer resumable-stream teardown ([#11](https://github.com/zirkelc/ai-resumable-stream/issues/11)) ([e84e7f9](https://github.com/zirkelc/ai-resumable-stream/commit/e84e7f928f0658f97351c39d6bb3f73d8f1dea5d))

## [1.3.0](https://github.com/zirkelc/ai-resumable-stream/compare/v1.2.1...v1.3.0) (2026-04-02)


### Features

* add onFlush callback to startStream for post-drain cleanup ([04b97cb](https://github.com/zirkelc/ai-resumable-stream/commit/04b97cb3931d522cb60c6d16d6559c5c7d319bd3))


### Bug Fixes

* remove old files ([4ad2796](https://github.com/zirkelc/ai-resumable-stream/commit/4ad2796ecae5097d9dd86953088713cbddbff554))
* skills ([a40a1d9](https://github.com/zirkelc/ai-resumable-stream/commit/a40a1d9d921b44376591e123bd77a3de40f462c6))

## [1.2.1](https://github.com/zirkelc/ai-resumable-stream/compare/v1.2.0...v1.2.1) (2026-03-24)


### Bug Fixes

* switch to single drain loop for memory efficiency ([#8](https://github.com/zirkelc/ai-resumable-stream/issues/8)) ([e567227](https://github.com/zirkelc/ai-resumable-stream/commit/e567227ea70679dab2b5e520707324012ad20bf9))

## [1.2.0](https://github.com/zirkelc/ai-resumable-stream/compare/v1.1.1...v1.2.0) (2026-02-17)


### Features

* inline SSE conversion utils from ai-stream-utils ([218246a](https://github.com/zirkelc/ai-resumable-stream/commit/218246a565076d8c43f473f3916cd8774d9bbf63))

## [1.1.1](https://github.com/zirkelc/ai-resumable-stream/compare/v1.1.0...v1.1.1) (2026-02-13)


### Bug Fixes

* add types field to package.json ([ec7525e](https://github.com/zirkelc/ai-resumable-stream/commit/ec7525e032e550b218db7d5f54555f3fc8083768))

## 1.1.0 (2026-02-13)


### Bug Fixes

* add release please ([11b9f75](https://github.com/zirkelc/ai-resumable-stream/commit/11b9f7574b68b947b3e2ebcb83b0f239a33d8143))
* missing d.ts types ([5c3d7d8](https://github.com/zirkelc/ai-resumable-stream/commit/5c3d7d82427bd12e5520b8a06d50100f5c46307f))
