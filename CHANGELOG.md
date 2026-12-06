# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added — slice 1 (ProduceRequest + ProduceResponse)

- `WireRecord` / `WireHeader` types + `encodeWireRecord` / `decodeWireRecord` for the wire v1 record layout: `offset i64 | timestamp i64 | key u32-bytes | value u32-bytes | header-count u32 | repeated [u32-string key, u32-bytes value]`.
- `encodeProduceRequest` / `decodeProduceRequest`: `topic(u32-string) | partition(u32) | record`.
- `encodeProduceResponse` / `decodeProduceResponse`: `offset(i64)`.
- `Writer.writeLongString` / `Reader.readLongString`: u32-length-prefixed UTF-8 helpers for holocron-style identifiers (topics, groups) that may exceed the 0xFFFF ceiling of the u16 short-string encoding.
- Fixture-pinned conformance tests for `ProduceRequest` + `ProduceResponse` in `test/wire.test.ts`.

### Added — slice 0 (initial scaffold)

- Project scaffold: `package.json` (ESM only, Node 20+), strict `tsconfig.json`, biome lint+format config.
- Wire v1 primitives in `src/wire.ts`:
  - `OpCode`, `Status`, `CredentialKind` enums tracking the Go `proto` package byte values.
  - `encodeFrame` / `decodeFrame` for the `opcode | u32-be body-length | body` envelope.
  - `Writer` / `Reader` streaming primitives.
  - `encodeHandshakeRequest` / `encodeHandshakeResponse` plus decode counterparts, pinned byte-for-byte against the main repo's `wire-v1-fixtures.json`.
  - `readStatus` maps every non-OK broker status to its typed subclass in `src/errors.ts`.
- `Record`, `Header`, `PartitionRef` types and `makeRecord` convenience constructor.
- Typed error hierarchy mirroring the Python SDK: `HolocronError`, `ProtocolError`, `UnknownTopicError`, …, `InternalError`.
- Fixture-driven conformance test suite (`test/wire.test.ts`) and `scripts/refresh-fixtures.ts`.
- CI workflow: lint + typecheck, test matrix on Node 20 / 22 / 24, fixture-drift detector against the main repo.
