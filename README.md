# holocron-typescript

TypeScript SDK for the [Holocron](https://github.com/jedi-knights/holocron) message broker.

![CI](https://github.com/jedi-knights/holocron-typescript/actions/workflows/ci.yml/badge.svg)
![Maturity](https://img.shields.io/badge/maturity-pre--alpha-orange)
![Node](https://img.shields.io/badge/node-20%2B-339933?logo=node.js&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **Status:** Pre-alpha. This SDK is being built against the stable
> [wire v1 contract](https://github.com/jedi-knights/holocron/blob/main/docs/wire-v1.md).
> The first npm release will ship a synchronous `Client` with
> `connect` / `publish` / `fetch` / `subscribe` / `highWater` /
> `createTopic`, tested byte-for-byte against the shared
> [`wire-v1-fixtures.json`](https://github.com/jedi-knights/holocron/blob/main/docs/wire-v1-fixtures.json)
> fixture file. Consumer groups, idempotent producer, and
> compression follow in subsequent releases.

## Table of contents

- [Overview](#overview)
- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Development](#development)
- [Contributing](#contributing)
- [License](#license)

## Overview

Holocron is a Go-native distributed log broker — append-only topics, per-partition strict ordering, replayable consumers, Raft replication. The reference Go SDK ships in the [main repository](https://github.com/jedi-knights/holocron).

This repository is the **TypeScript client**. It mirrors the Python SDK in [`jedi-knights/holocron-python`](https://github.com/jedi-knights/holocron-python) and targets the same wire v1 contract — so a service rewriting from Python to TypeScript (or vice versa) sees the same semantics on the broker side.

For an introduction to brokers, topics, and consumer groups, see [What is event-driven architecture?](https://github.com/jedi-knights/holocron/blob/main/docs/eda.md) in the broker repo.

## Features

What's shipped today:

- `encodeFrame` / `decodeFrame` for the wire v1 framing (`opcode | u32-be body-length | body`)
- `HandshakeRequest` / `HandshakeResponse` encode/decode — byte-for-byte compatible with the Go `proto` package, pinned to the shared fixture file
- `ProduceRequest` / `ProduceResponse` + `WireRecord` + `WireHeader` encode/decode — fixture-pinned
- `FetchRequest` encode/decode with `Codec` enum for the accept-codec negotiation
- `MetadataRequest` / `MetadataResponse` for partition-count lookups
- `HighWaterRequest` / `HighWaterResponse` for per-partition lag queries
- `CreateTopicRequest` encode/decode (response = bare Status byte via `readStatus`)
- `DefaultPartitioner` — FNV-1a 32-bit over the key, Go-compatible; keyless records round-robin
- `FetchResponse` encode (codec=None) + decode (codec=None or LZ4) with CRC32C-framed records
- `ProduceBatchRequest` / `ProduceBatchResponse` encode/decode
- `crc32c` (Castagnoli, Go-compatible)
- `connectTcp` / `connectTls` / `TcpTransport` — Node TCP + TLS transports with handshake, frame reassembly, and per-connection request serialisation
- `Client` — user-facing SDK: `connect` / `publish` / `publishBatch` / `fetch` / `subscribe` / `commit` / `joinGroup` / `heartbeat` / `leaveGroup` / `metadata` / `highWater` / `createTopic` / `updateTopicConfig` / `deleteTopic` / `listTopics` / `listGroups` / `describeGroup` / `deleteGroup` / `listGroupOffsets` / `clusterStatus` / `clusterMembers` / `addVoter` / `removeVoter` / `listSegments` / `fetchSegmentChunk` / `close` with sensible defaults — full wire v1 opcode coverage
- `client.subscribe` — async-iterator consumer loop with AbortSignal support and optional stop-at-high-water replay mode
- `Writer` / `Reader` primitives: u8/u16/u32/i64, short/long strings, long opaque bytes
- Idempotent producer (`idempotent: true` on `Client.connect` — broker-side dedup via per-partition sequence headers)
- Producer linger (`lingerMs` on `Client.connect` — individual `publish` calls coalesce into a single `publishBatch` within the window)
- Typed error hierarchy mapped from broker `Status` codes
- `ConsumerGroupSession` — tracks `(memberID, generation, assignments)` with a background heartbeat loop and auto-rejoin on rebalance; exposes `onRebalance`, group-prefilled `commit`, a `consume({ handler })` one-shot fetch + commit iterator, and `close` that leaves cleanly
- Fixture-driven conformance test suite (178 passing tests)

What's planned (tracking the [multi-model roadmap](https://github.com/jedi-knights/holocron/blob/main/docs/multimodel/roadmap.md)):

- Isomorphic transport (WebSocket for browser targets)
- `holocron/mqtt` submodule for MQTT 5.0 via the broker's MQTT wire adapter

## Requirements

- Node **20 or newer**
- A running [Holocron broker](https://github.com/jedi-knights/holocron) once network transport lands

## Installation

From npm (after first release):

```bash
npm install holocron-sdk
```

The **npm package is `holocron-sdk`** (matching the Python SDK's PyPI name) but the **import root is `holocron-sdk`** — code reads the same across the Go, Python, and TypeScript SDKs:

```typescript
import { encodeHandshakeRequest, CredentialKind, WIRE_VERSION } from "holocron-sdk";
```

From source:

```bash
git clone https://github.com/jedi-knights/holocron-typescript.git
cd holocron-typescript
npm install
npm run build
```

## Usage

Connect to a broker, publish, and consume:

```typescript
import { Client } from "holocron-sdk";

const client = await Client.connect({ host: "127.0.0.1", port: 9092 });

await client.createTopic({ name: "events", partitionCount: 4 });

// Single-record publish.
const r = await client.publish("events", {
  key: "user-42",
  value: JSON.stringify({ action: "login" }),
});
console.log(`produced at partition ${r.partition}, offset ${r.offset}`);

// Batched publish — all records land contiguously starting at baseOffset.
const batch = await client.publishBatch("events", [
  { key: "user-42", value: "login" },
  { key: "user-42", value: "click" },
  { key: "user-42", value: "checkout" },
]);
console.log(`batch at partition ${batch.partition}, baseOffset ${batch.baseOffset}`);

// Consume — async-iterator loop, one record at a time. Set
// stopAtHighWater:true for a bounded replay (stops when caught up);
// omit it to long-poll indefinitely. An AbortSignal can break the
// loop cleanly from outside.
for await (const rec of client.subscribe("events", batch.partition, {
  fromOffset: 0n,
  stopAtHighWater: true,
})) {
  console.log(`@${rec.offset}: ${new TextDecoder().decode(rec.value)}`);
}

await client.close();
```

### Consumer groups

```typescript
import { Client, ConsumerGroupSession } from "holocron-sdk";

const client = await Client.connect({ host: "127.0.0.1", port: 9092 });

const session = await ConsumerGroupSession.start(client, {
  group: "analytics",
  topics: ["events"],
});

session.onRebalance((assignments) => {
  console.log("new assignments:", assignments);
});

// One-shot fetch + commit loop. The handler fires once per record
// (sequentially across partitions). Commit happens AFTER the handler
// resolves — a throw rolls the record back. stopAtHighWater:true
// exits when every partition reports an empty pass (drain-and-exit
// for ETL batch / tests); omit it to long-poll indefinitely.
await session.consume({
  handler: async (rec, ctx) => {
    console.log(`@${ctx.topic}/${ctx.partition} #${rec.offset}:`, new TextDecoder().decode(rec.value));
  },
  stopAtHighWater: true,
});

await session.close(); // leaves the group + stops the heartbeat loop
```

### TLS

Pass a `tls` field on `Client.connect` to dial the broker's TLS listener (or mTLS; add `cert` + `key` for client-cert auth):

```typescript
import { readFileSync } from "node:fs";
import { Client } from "holocron-sdk";

const client = await Client.connect({
  host: "broker.example.com",
  port: 9093,
  tls: {
    ca: readFileSync("/etc/holocron/ca.pem"),
    // mTLS: present a client cert signed by a CA the broker trusts
    cert: readFileSync("/etc/holocron/client.pem"),
    key: readFileSync("/etc/holocron/client-key.pem"),
  },
});
```

For wire-level work (drive the socket yourself, build a custom transport, etc.) the package also exports every encode/decode function, the `Codec` / `Status` / `OpCode` enums, the `Writer` / `Reader` primitives, and `connectTcp` / `connectTls` / `TcpTransport` directly:

```typescript
import { encodeFrame, encodeHandshakeRequest, OpCode, CredentialKind, WIRE_VERSION } from "holocron-sdk";

const body = encodeHandshakeRequest({
  version: WIRE_VERSION,
  kind: CredentialKind.APIKey,
  credential: new TextEncoder().encode("example-api-key"),
});
const frame = encodeFrame({ op: OpCode.Handshake, body });
// socket.write(frame)
```

A full `Client` with `.connect()` / `.publish()` / `.fetch()` ships in the first release.

## Development

```bash
npm install            # install deps
npm run build          # tsc → dist/
npm test               # vitest conformance + unit tests
npm run typecheck      # tsc --noEmit
npm run lint           # biome check
npm run fixtures:refresh   # pull latest wire-v1-fixtures.json from main repo
```

The conformance tests load `test/fixtures/wire-v1-fixtures.json` and assert that every TS encoder's output matches the Go reference byte-for-byte. The fixture file is produced by `scripts/wire-capture` in the main repo; `npm run fixtures:refresh` downloads the current `main` copy. CI gates on no drift.

## Contributing

Issues and pull requests are welcome. Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) before opening a PR. The short version:

- One PR, one concern. Conventional Commits for the title and body.
- Every new opcode encoder/decoder adds a fixture-pinned conformance test.
- Match the Python SDK's semantics on anything a caller observes — behavioural parity is the contract.

## License

[MIT](LICENSE).
