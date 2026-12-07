# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added — slice 29 (fetchSegmentChunk)

- `client.fetchSegmentChunk({ topic, partition, base, kind, offset, maxBytes })` — reads a byte range from one segment file. Pair `base` + `kind` to address the file (`SegmentKind.Log` = `.log` / record bytes; `SegmentKind.Idx` = `.idx` / sparse index); `(offset, maxBytes)` bounds the read. Returns up to `maxBytes`; a short response signals end-of-file at the segment's listed size (what `listSegments` reported). Used by backup / mirror tools to pull segment contents in self-consistent chunks.
- `SegmentKind` exported as both a value and a type from the package root.
- `FetchSegmentChunkRequest` / `FetchSegmentChunkResponse` encode/decode. Request body is `topic (u32-string) | partition (u32) | base (i64) | kind (u8) | offset (i64) | maxBytes (u32)`; response is `bytes (u32-length-prefixed opaque bytes)`.
- Fixtures refreshed from the main repo (adds `FetchSegmentChunkRequest` and `FetchSegmentChunkResponse`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering a mid-file read and an EOF read.
- **Closes wire v1 opcode coverage** — every opcode defined by the Holocron wire protocol is now implemented in the TS SDK.

### Added — slice 28 (listSegments)

- `client.listSegments(topic, partition): Promise<readonly SegmentInfo[]>` — enumerates the on-disk segment manifest for a `(topic, partition)`. Segments are returned in ascending base-offset order; the highest-base entry is the broker's currently active segment. Each entry carries the `.log` / `.idx` sizes captured under the partition mutex, so backup / mirror tools can read a self-consistent prefix bounded by those sizes.
- `ListSegmentsRequest` / `ListSegmentsResponse` encode/decode. Request body is `topic (u32-string) | partition (u32)`; response is `[u32 count]` + per segment `[base (i64), logSize (i64), idxSize (i64)]`.
- `SegmentInfo` / `ListSegmentsRequest` / `ListSegmentsResponse` types exported from the package root.
- Fixtures refreshed from the main repo (adds `ListSegmentsRequest` and `ListSegmentsResponse`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering a three-segment manifest and an empty one.

### Added — slice 27 (addVoter + removeVoter)

- `client.addVoter(id, addr)` — leader-only RPC to admit a new voter to the Raft config. Exposes OpCode 0x0E.
- `client.removeVoter(id)` — leader-only RPC to evict a voter. Exposes OpCode 0x0F.
- Both throw `NotLeaderError` when dialled against a follower — callers can redirect via `clusterStatus`'s `leaderAddr`.
- `AddVoterRequest` / `RemoveVoterRequest` encode/decode. Request bodies: `AddVoter` = `id (u32-string) | addr (u32-string)`; `RemoveVoter` = `id (u32-string)`. Both responses are a bare Status byte via the frame layer.
- Fixtures refreshed from the main repo (adds `AddVoterRequest` and `RemoveVoterRequest`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering the happy path and the `NotLeader` redirect for each RPC.
- Completes wire v1 Raft-admin coverage — `clusterStatus` / `clusterMembers` for observation, `addVoter` / `removeVoter` for membership change.

### Added — slice 26 (clusterMembers)

- `client.clusterMembers(): Promise<readonly ClusterMember[]>` — returns the current Raft voter roster as `(id, addr)` tuples. Any broker can serve this — the call is routed locally. Pair with `clusterStatus` to see both the roster and who the respondent thinks the leader is.
- `ClusterMembersRequest` / `ClusterMembersResponse` encode/decode. Request body is empty; response is `[u32 count]` + per voter `[id (u32-string), addr (u32-string)]`.
- `ClusterMember` / `ClusterMembersRequest` / `ClusterMembersResponse` types exported from the package root.
- Fixtures refreshed from the main repo (adds `ClusterMembersRequest` and `ClusterMembersResponse`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering a three-voter cluster and a single-node cluster.

### Added — slice 25 (clusterStatus)

- `client.clusterStatus(): Promise<ClusterStatusResponse>` — asks the responding broker for its Raft leader view. Returns the broker's `nodeID`, whether it currently holds leadership, and the `leaderID` + `leaderAddr` it last observed (both may be empty during an election). Each broker answers from its own perspective — hitting different brokers can produce different views mid-election.
- `ClusterStatusRequest` / `ClusterStatusResponse` encode/decode. Request body is empty; response is `nodeID (u32-string) | isLeader (u8) | leaderID (u32-string) | leaderAddr (u32-string)`.
- `ClusterStatusRequest` / `ClusterStatusResponse` types exported from the package root.
- Fixtures refreshed from the main repo (adds `ClusterStatusRequest` and `ClusterStatusResponse`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering the follower and self-leader cases.

### Added — slice 24 (updateTopicConfig)

- `client.updateTopicConfig({ name, retentionMs, segmentBytes })` — tunes a topic's retention and segment-size settings without recreating it. `partitionCount` is intentionally not modifiable (changing it would break per-partition ordering invariants for already-produced records). Pass `0n` on either knob to revert to the broker's default.
- `UpdateTopicConfigRequest` encode/decode. Body is `name (u32-string) | retentionMs (i64) | segmentBytes (i64)`; response is a bare Status byte via the frame layer.
- Fixtures refreshed from the main repo (adds `UpdateTopicConfigRequest`).
- Fixture-pinned conformance test plus Client-level mock-broker tests covering the happy path and the `UnknownTopic` rejection.
- Completes wire v1 admin CRUD coverage — `create` / `update` / `delete` / `list` for topics; `list` / `describe` / `delete` / `listOffsets` for groups.

### Added — slice 23 (listGroupOffsets)

- `client.listGroupOffsets(group): Promise<readonly GroupOffsetEntry[]>` — enumerate a consumer group's committed cursor across every `(topic, partition)` it has touched. Each entry also carries the partition's current high-water, so operators can derive `lag = highWater - committed` without a second round-trip.
- `committed === -1n` (`NoOffset`) means the partition was assigned but never committed.
- `ListGroupOffsetsRequest` / `ListGroupOffsetsResponse` encode/decode. Request body is `group (u32-string)`; response is `[u32 count]` + per entry `[topic (u32-string), partition (u32), committed (i64), highWater (i64)]`.
- `GroupOffsetEntry` type exported from the package root.
- Fixtures refreshed from the main repo (adds `ListGroupOffsetsRequest` and `ListGroupOffsetsResponse`).
- Fixture-pinned conformance tests plus Client-level mock-broker tests covering caught-up / lagging / never-committed cursor states.

### Added — slice 22 (deleteGroup)

- `client.deleteGroup(name)` — irreversible removal of a consumer group from the broker's registry. Discards committed offsets, member registry, and assignments. Completes group-admin CRUD alongside `listGroups` and `describeGroup`.
- `DeleteGroupRequest` encode/decode. Body is a single `u32-string` group name; response is a bare Status byte via the frame layer.
- Fixtures refreshed from the main repo (adds `DeleteGroupRequest`).
- Fixture-pinned conformance test plus Client-level mock-broker test covering the happy path.

### Added — slice 21 (describeGroup)

- `client.describeGroup(group): Promise<DescribeGroupResponse>` — per-group detail over OpCode 0x15. Returns the group's name, current generation, subscription, and each member's assigned partitions. Pair with `listGroups` for operator-style observability.
- `DescribeGroupRequest` / `DescribeGroupResponse` encode/decode. Request body is `group (u32-string)`; response is `name (u32-string) | generation (u32) | topicCount (u32) | topic (u32-string) * topicCount | memberCount (u32) | per member [memberID (u32-string), partitionCount (u32), per partition [topic (u32-string), partition (u32)]]`.
- `MemberAssignment` type exported; partition tuples reuse the public `PartitionRef { topic, partition }` shape rather than introducing a second `Index`-named type.
- Fixtures refreshed from the main repo (adds `DescribeGroupRequest` and `DescribeGroupResponse`).
- Fixture-pinned conformance tests for both opcodes plus a Client-level mock-broker test seeding full per-member detail.

### Added — slice 20 (listGroups)

- `client.listGroups(): Promise<readonly GroupSummary[]>` — operator-style discovery over OpCode 0x14. Returns every consumer group the manager knows about with its current generation, live member count, and subscription list. Order is unspecified.
- `ListGroupsRequest` / `ListGroupsResponse` encode/decode. Request body is empty; response is `[u32 count]` + per-group `[name (u32-string), generation (u32), memberCount (u32), topicCount (u32), topic (u32-string) * topicCount]`.
- `GroupSummary` type exported from the package root.
- Fixtures refreshed from the main repo (adds `ListGroupsRequest` and `ListGroupsResponse`).
- Fixture-pinned conformance tests for both opcodes plus Client-level mock-broker tests covering a populated broker and an empty one.

### Added — slice 19 (deleteTopic)

- `client.deleteTopic(name)` — irreversible removal of a topic and every record on it. Throws `UnknownTopicError` when the topic doesn't exist, `UnauthorizedError` / `ForbiddenError` on principal-scoped failures.
- `DeleteTopicRequest` encode/decode. Body is a single `u32-string` topic name; response is a bare Status byte via the frame layer.
- Fixtures refreshed from the main repo (adds `DeleteTopicRequest`).
- Fixture-pinned conformance test plus Client-level mock-broker tests covering the happy path and the UnknownTopic rejection.

### Added — slice 18 (listTopics)

- `client.listTopics(): Promise<readonly TopicConfig[]>` — discovery op that returns every topic the broker knows about. Order is unspecified. The caller sees only topics its principal is allowed to see (operator principals see every topic; tenant principals see their own topics plus unowned topics).
- `ListTopicsRequest` / `ListTopicsResponse` encode/decode. Request body is empty; response is `[u32 count]` + per-topic `[name (u32-string), partitionCount (u32), retentionMs (i64), segmentBytes (i64), account (u32-string)]`.
- `TopicConfig` type exported from the package root.
- Fixtures refreshed from the main repo (adds `ListTopicsRequest` and `ListTopicsResponse`).
- Fixture-pinned conformance tests for both opcodes plus Client-level mock-broker tests covering a populated broker and an empty one.

### Added — slice 17 (acceptCodec plumbing)

- `SubscribeOptions.acceptCodec` — `client.subscribe` now forwards the caller's accept codec on every inner fetch. Previously LZ4 was only reachable via raw `client.fetch`.
- `ConsumeOptions.acceptCodec` — same for `session.consume`. Callers that want LZ4-compressed response bodies on a group-consume loop opt in once; the SDK decompresses transparently.
- Default behavior is unchanged (`Codec.None`) — the broker returns uncompressed bodies unless the caller explicitly asks for LZ4.
- Tests cover: `client.fetch` forwards the default and the LZ4 opt-in; `client.subscribe` forwards LZ4 on every inner fetch; `session.consume` forwards LZ4 on every inner fetch.

### Added — slice 16 (LZ4 FetchResponse decode)

- `decodeFetchResponse` now accepts `codec=LZ4`. The wire layout the broker emits is `[codec=1][uncompressedLen u32][compressed bytes]`; the compressed body inflates to the same `count(u32) + framed records` payload as `codec=None` and the rest of the pipeline is unchanged.
- Hand-rolled LZ4 block decoder in `src/lz4.ts` — zero dependencies, ~100 LOC, handles 255-chain length extensions, byte-by-byte match copy (so run-length patterns with `offset < matchLen` decode correctly), and boundary checks on every read.
- Callers opt in by passing `acceptCodec: Codec.LZ4` on `client.fetch` — the SDK already carried that field on `FetchOptions`, this slice makes it functional.
- New `FetchResponse_LZ4` fixture refreshed from the main repo pins the decoder byte-for-byte against the Go reference.
- Tests cover: the new conformance fixture, literals-only block, 15+ literal-length chain extension, decoded-size mismatch, and a match-offset-before-start-of-output rejection.

### Added — slice 15 (session.consume iterator)

- `session.consume({ handler, batchSize?, maxWaitMs?, stopAtHighWater?, signal? })` — one-shot fetch + commit loop on top of `ConsumerGroupSession`. Invokes the handler once per record, sequentially, across the current `session.assignments`; commits after each handler resolves successfully.
- Records within one partition are strictly ordered; partitions interleave per round-robin pass. Rebalances are honoured between passes — the next pass reads `session.assignments` fresh.
- Commit happens AFTER the handler resolves — a thrown handler rolls the record back (next `consume` call on the same group will retry it) and stops the loop.
- `stopAtHighWater: true` exits when every partition reports an empty fetch in the same pass (drain-and-exit workloads like ETL batch jobs and tests). Default `false` long-polls indefinitely.
- `AbortSignal` support — checked at pre-fetch and pre-handler points so a cooperative abort returns promptly without discarding an in-flight commit.
- Starting offset per partition is `committedOffset + 1` from the current assignment, or 0 for partitions that have never been committed under this group.
- `ConsumeContext`, `ConsumeHandler`, `ConsumeOptions` types exported from the package root.
- Tests cover: happy-path per-partition round-robin with auto-commit; handler-throw stops the loop and skips the thrower's commit; `stopAtHighWater` exits cleanly on an empty pass; `AbortSignal` short-circuits between records; `committedOffset + 1` is used as the resume cursor.

### Added — slice 14 (ConsumerGroupSession facade)

- `ConsumerGroupSession` class in `src/consumer-group.ts` — stateful wrapper over the three wire-level consumer-group opcodes. Owns the group identity (`memberID` + `generation`) and runs a background heartbeat loop so callers only think about assignments and offsets.
- `ConsumerGroupSession.start(client, { group, topics, heartbeatMaxWaitMs?, heartbeatIntervalMs? })` joins the group and returns a ready session. The heartbeat loop long-polls with `heartbeatMaxWaitMs` (default 30 s) and auto-rejoins on `rebalanceNeeded`.
- `session.onRebalance(cb)` — register a callback fired after each rebalance-triggered rejoin with the fresh assignments.
- `session.assignments` / `session.generation` — read current state (mutates on rebalance).
- `session.commit(topic, partition, offset)` — group-prefilled wrapper over `client.commit`.
- `session.close()` — leaves the group and stops the heartbeat loop. Idempotent.
- Fetching is NOT driven by the session today — callers run their own `fetch` / `subscribe` loop against `session.assignments`.
- Tests cover: start populates memberID/generation/assignments, commit routes through the session's group, rebalance signal triggers rejoin + onRebalance callback with updated assignments, close calls leaveGroup, double-close is idempotent.

### Added — slice 13 (Consumer-group wire ops)

- `JoinGroupRequest` / `JoinGroupResponse` encode/decode. Members pass an empty `memberID` on first join (broker assigns one) or their prior assigned ID when rejoining after a rebalance signal. Response carries the assigned ID, the current `generation`, and per-partition assignments with each partition's committed offset — `-1n` (`NoOffset`) for partitions never committed under this group.
- `HeartbeatRequest` / `HeartbeatResponse` encode/decode. `maxWaitMs > 0` turns the call into a long-poll — the broker holds the response until a rebalance is needed or the deadline elapses.
- `LeaveGroupRequest` encode/decode. Response is a bare Status byte via the frame layer. Clean-shutdown path — avoids the session-expiry wait before the broker reassigns this member's partitions.
- `AssignmentEntry` type + `NoOffset` sentinel exported.
- `Client` gains `joinGroup` / `heartbeat` / `leaveGroup` low-level methods. The high-level facade (automatic heartbeat loop + rebalance-triggered rejoin) ships in a follow-up slice.
- Fixtures refreshed from the main repo (adds 5 consumer-group entries).
- Fixture-pinned conformance tests for all 5 new opcodes plus Client-level mock-broker tests covering member-id assignment, generation bumps, committed-offset carry-forward, rebalance signal, and leave-group clean shutdown.

### Added — slice 12 (Commit opcode)

- `CommitRequest` encode/decode. Body layout: `group(u32-string) | topic(u32-string) | partition(u32) | offset(i64)`. Response is a bare Status byte via the frame layer.
- `client.commit({ group, topic, partition, offset })` persists a consumer-group offset. After a successful commit, a subsequent process restart can resume reading from `offset + 1` on that `(group, topic, partition)` triple.
- Refreshed fixtures from the main repo (adds `CommitRequest`).
- Fixture-pinned conformance test + Client-level integration test covering overwrite-on-same-partition + per-partition isolation.

### Added — slice 11 (Producer linger)

- `Client.connect({ lingerMs, lingerMaxRecords? })` opts the client into producer linger. When `lingerMs > 0`, individual `publish` calls accumulate per partition and flush as a single `publishBatch` after the window elapses — or earlier if the buffer hits `lingerMaxRecords` (default 1024).
- Each caller's `publish` promise resolves with the broker-assigned offset for their specific record (`baseOffset + i`).
- Combines cleanly with `idempotent: true`: the batch flush stamps consecutive sequences for every record it carries.
- `client.close()` now flushes pending linger batches before tearing down the transport, so an open batch can't be lost at shutdown.
- Tests cover: 5-publish coalesce into one batch with consecutive offsets; `lingerMaxRecords` forces an early flush; idempotent+linger stamps `[0n, 1n, 2n, 3n]`; close flushes pending publishes.

### Added — slice 10 (Idempotent producer)

- `Client.connect({ idempotent: true })` enables broker-side deduplication. A fresh client generates a random 128-bit producer ID (hex-encoded, 32 chars) and stamps two headers on every record:
  - `holocron.producer.id` — the producer identity
  - `holocron.producer.seq` — monotonic per-partition u64, big-endian, starting at 0
- Combined with broker-side dedup, a retry of an already-applied write becomes a no-op instead of a duplicate record.
- Applies to both `publish` and `publishBatch`. A batch stamps consecutive sequences for all records, advancing the per-partition counter by `records.length`.
- `client.isIdempotent` getter exposes whether the client is in idempotent mode.
- Module-level helpers exported for callers that want to drive stamping by hand: `newProducerID`, `encodeIdempotencySeq`, `stampIdempotencyHeaders`, plus the two header-key constants.
- Tests pin: hex-shape of generated IDs; cryptographic uniqueness (100 IDs, 100 distinct); byte-exact big-endian sequence encoding; stamping order (id before seq, both after user headers); non-mutation; headers reach the broker + seq advances per partition; idempotent batches produce `[0, 1, 2, ...]` on a single partition.

### Added — slice 9 (TLS transport)

- `connectTls({ host, port, tls, credential?, connectTimeoutMs? })` — new transport factory wrapping `tls.connect`. Mirrors `connectTcp` otherwise: the handshake + frame layer are identical inside the TLS tunnel.
- `TlsTransportOptions` extends `TcpTransportOptions` with a `tls` field carrying standard Node `tls.ConnectionOptions` (`ca`, `cert`, `key`, `rejectUnauthorized`, `servername`, …).
- `Client.connect` auto-selects the transport — `tls` present → `connectTls`, else `connectTcp`. Callers can switch plain ↔ TLS by adding the field.
- Self-signed test fixtures at `test/fixtures/tls/{cert,key}.pem` (P-256, SAN for `localhost`/127.0.0.1/::1, 10-year validity).
- Integration test: real `tls.createServer` in-process + `connectTls` round-trip. Also verifies default hostname-verification rejects the self-signed cert when no CA is pinned.

### Added — slice 8 (Client.subscribe async-iterator)

- `client.subscribe(topic, partition, { fromOffset, batchSize?, maxWaitMs?, stopAtHighWater?, signal? })` returns an `AsyncIterableIterator<WireRecord>` that yields records in offset order.
- Idle-tail fetches (empty record batches) are long-polled silently; set `stopAtHighWater: true` to turn the iterator into a one-shot replay that terminates when caught up.
- `AbortSignal` support — aborting mid-iteration resolves the next `.next()` with `{ done: true }` cleanly. Caller `break` / `return` works out of the box via the generator-protocol contract.
- Tests cover: full replay stops at high-water, `AbortSignal` honoured between records.

### Added — slice 7 (Client.fetch + Client.publishBatch)

- `client.fetch(topic, partition, { fromOffset, maxRecords?, maxWaitMs?, acceptCodec? })` → `{ topic, partition, codec, records }`. Empty `records` signals "nothing new within `maxWaitMs`" (the broker's idle-tail convention), not an error — callers loop against the result.
- `client.publishBatch(topic, inputs[], partition?)` → `{ topic, partition, baseOffset, count }`. Records land contiguously; record `i` is at `baseOffset + i`. Partition selection mirrors `publish`: explicit arg wins, else the Partitioner picks from the first record's key.
- `FetchOptions`, `FetchResult`, `PublishBatchResult` exported from the public surface.
- Tests cover: empty tail returns zero records, `fromOffset` skips earlier records, batch assigns consecutive offsets, next `publish` after a batch lands at `baseOffset + count`, empty batch input throws.

### Added — slice 6 (FetchResponse + ProduceBatch + CRC32C)

- `FetchResponse` encode/decode. Body layout: `codec(u8) | count(u32) | repeated framed-record`. Each framed record is `u32 body-length | body | u32 crc32c`, matching the broker's on-disk format byte-for-byte. **Codec=None only** today; LZ4 ships when a decoder dependency lands.
- `ProduceBatchRequest` / `ProduceBatchResponse` encode/decode. The request body is `topic(u32-string) | partition(u32) | codec(u8) | count(u32) | records...` with records inline (no framing, no CRC — framing is response-side only). The response carries `baseOffset(i64) | count(u32)`; a record at position `i` in the batch lands at `baseOffset + i`.
- `encodeFramedRecord` / `decodeFramedRecord` — the wire-v1 record framing used in FetchResponse. The decoder verifies the trailing CRC32C and throws `ProtocolError` on mismatch.
- `src/crc32c.ts` exposes a software CRC32C (Castagnoli) that matches Go's `hash/crc32` byte-for-byte, pinned against RFC-3720-style reference vectors (`""` → `0x00000000`, `"123456789"` → `0xe3069283`, `"abc"` → `0x364b3fb7`, …). Table-driven Sarwate implementation, lazily initialised.
- Fixtures refreshed from the main repo (adds `FetchResponse`, `ProduceBatchRequest`, `ProduceBatchResponse`).
- Fixture-pinned conformance tests for all three new opcodes plus the CRC32C reference-vector suite.

### Added — slice 5 (Client facade)

- `Client` class in `src/client.ts` — the first user-facing SDK surface. Wraps a `Transport` + `Partitioner` so callers don't think about frames, opcodes, or the handshake.
- `Client.connect({ host, port, credential?, partitioner? })` — static factory that dials a broker, runs the handshake, and returns a ready client. Defaults the partitioner to `DefaultPartitioner`.
- `client.publish(topic, { key?, value?, timestampMs?, headers?, partition? })` → `{ topic, partition, offset }`. Accepts `string | Uint8Array` payloads with automatic UTF-8 encoding. Partition selection: explicit `partition` wins; else `DefaultPartitioner` picks via FNV-1a (keyed) or round-robin (keyless).
- `client.metadata(topic)` → `{ partitionCount }`, cached for the lifetime of the client (wire v1 guarantees partition count is immutable per topic).
- `client.highWater(topic, partition)` → `bigint` — the next offset the broker would assign; use to compute consumer lag.
- `client.createTopic({ name, partitionCount?, retentionMs?, segmentBytes?, compacted? })` — sensible defaults for every optional field.
- `client.close()` — closes the underlying transport. Idempotent.
- In-process mock-broker tests cover: publish returns the assigned offset + same-key-same-partition consistency; explicit partition routing; metadata caching; `UnknownTopicError` mapping; `highWater` reflects published count; `createTopic` success + `TopicExistsError` mapping; custom Partitioner override.

### Added — slice 4 (TCP transport)

- `Transport` interface + `TcpTransport` implementation in `src/transport.ts`.
- `connectTcp({ host, port, credential?, connectTimeoutMs? })` convenience constructor: opens the socket, runs the wire-v1 handshake, returns a ready `Transport`. Rejects (and tears the socket down) if the handshake is rejected or the connect deadline elapses.
- Frame reassembly: a single TCP read may deliver part of one frame or several back-to-back; `TcpTransport` buffers and emits whole frames via `decodeFrame`.
- Request serialisation: wire v1 has no reqID in the envelope, so the transport holds at most one in-flight request per connection and queues the rest. Matches the Go SDK's connection shape.
- Error normalisation: every teardown path (socket error, remote close, caller close) rejects pending requests with a `ProtocolError`, so callers only need to catch the `HolocronError` hierarchy.
- In-process mock-server tests covering: handshake success, VersionMismatch handshake rejection, strict in-flight serialisation, mid-flight server close, and a chunked response split across two TCP writes.

### Added — slice 3 (CreateTopicRequest + Partitioner)

- `encodeCreateTopicRequest` / `decodeCreateTopicRequest`: `name(u32-string) | partitionCount(u32) | retentionMs(i64) | segmentBytes(i64) | compacted(u8)`. Response is a bare Status byte via the frame layer; use `readStatus` on the response body.
- `DefaultPartitioner` and `Partitioner` interface in `src/partitioner.ts`. FNV-1a 32-bit over the record key, matching Go's `hash/fnv` byte-for-byte so cross-language producers with the same key hit the same partition. Keyless records round-robin via an internal counter.
- `fnv1a32` exported for callers that want the raw hash (composite keys, debugging). Uses `Math.imul` to preserve 32-bit multiply semantics.
- `test/partitioner.test.ts` with the published FNV-1a reference vectors (`""` → `0x811c9dc5`, `"a"` → `0xe40c292c`, `"foobar"` → `0xbf9cf968`) plus consistency / round-robin / range sweeps.

### Added — slice 2 (read-side codec)

- `FetchRequest` encode/decode: `topic(u32-string) | partition(u32) | fromOffset(i64) | maxRecords(u32) | maxWaitMs(u32) | acceptCodec(u8)`. `Codec` enum (`None` / `LZ4`) for the `acceptCodec` byte.
- `MetadataRequest` / `MetadataResponse` encode/decode for topic partition-count lookups.
- `HighWaterRequest` / `HighWaterResponse` encode/decode for per-partition high-water offset queries (consumer lag computation).
- Fixture-pinned conformance tests for every new opcode. `FetchResponse` is deferred until a fixture is available in the main repo.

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
