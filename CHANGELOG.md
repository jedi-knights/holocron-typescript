# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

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
