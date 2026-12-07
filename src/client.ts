/**
 * `Client` — the user-facing SDK surface.
 *
 * Wraps a `Transport` and a `Partitioner` so callers don't think
 * about frames, opcodes, or the handshake. Each method maps to one
 * wire v1 opcode, encodes its body, sends a single framed request,
 * and decodes the response (or throws the mapped typed exception
 * on any non-OK status).
 *
 * Fetch lands in a follow-up slice — the FetchResponse layout is
 * not yet pinned by a fixture in the main repo.
 */

import { newProducerID, stampIdempotencyHeaders } from "./idempotency.js";
import { DefaultPartitioner, type Partitioner } from "./partitioner.js";
import type { Header, PartitionRef, Record } from "./record.js";
import { type TlsTransportOptions, type Transport, connectTcp, connectTls } from "./transport.js";
import {
  type ClusterMember,
  type ClusterStatusResponse,
  Codec,
  type CreateTopicRequest,
  type DescribeGroupResponse,
  type Frame,
  type GroupOffsetEntry,
  type GroupSummary,
  type HeartbeatResponse,
  type JoinGroupResponse,
  OpCode,
  type SegmentInfo,
  type SegmentKind,
  type TopicConfig,
  type WireRecord,
  decodeClusterMembersResponse,
  decodeClusterStatusResponse,
  decodeDescribeGroupResponse,
  decodeFetchResponse,
  decodeFetchSegmentChunkResponse,
  decodeHeartbeatResponse,
  decodeHighWaterResponse,
  decodeJoinGroupResponse,
  decodeListGroupOffsetsResponse,
  decodeListGroupsResponse,
  decodeListSegmentsResponse,
  decodeListTopicsResponse,
  decodeMetadataResponse,
  decodeProduceBatchResponse,
  decodeProduceResponse,
  encodeAddVoterRequest,
  encodeClusterMembersRequest,
  encodeClusterStatusRequest,
  encodeCommitRequest,
  encodeCreateTopicRequest,
  encodeDeleteGroupRequest,
  encodeDeleteTopicRequest,
  encodeDescribeGroupRequest,
  encodeFetchRequest,
  encodeFetchSegmentChunkRequest,
  encodeHeartbeatRequest,
  encodeHighWaterRequest,
  encodeJoinGroupRequest,
  encodeLeaveGroupRequest,
  encodeListGroupOffsetsRequest,
  encodeListGroupsRequest,
  encodeListSegmentsRequest,
  encodeListTopicsRequest,
  encodeMetadataRequest,
  encodeProduceBatchRequest,
  encodeProduceRequest,
  encodeRemoveVoterRequest,
  encodeUpdateTopicConfigRequest,
  readStatus,
} from "./wire.js";

/**
 * Options for `Client.connect`. Everything a caller needs to dial
 * a broker and start publishing. `partitioner` defaults to
 * `DefaultPartitioner` (FNV-1a 32-bit over the record key, Go-
 * compatible). Supply a `tls` field to dial a broker's TLS
 * listener instead of plain TCP — the entire bytestream is
 * wrapped and the wire format inside the TLS tunnel is unchanged.
 */
export interface ClientOptions extends TlsTransportOptions {
  readonly partitioner?: Partitioner;
  /**
   * Enable idempotent-producer semantics. When true, the client
   * generates a random 128-bit producer ID at construction time
   * and stamps `holocron.producer.id` + `holocron.producer.seq`
   * on every record it publishes. Combined with broker-side
   * deduplication, a retry of an already-applied write becomes
   * a no-op instead of a duplicate record.
   *
   * Sequence counters are per-partition and start at 0. Rolling
   * them back (e.g. for retries that duplicate the same record
   * on purpose) is not exposed here — when idempotent is on, the
   * broker is the source of truth for whether a write landed.
   */
  readonly idempotent?: boolean;

  /**
   * Producer-linger window in milliseconds. When > 0, `publish`
   * calls accumulate per partition and flush as a single
   * `publishBatch` after this delay (or when
   * `lingerMaxRecords` is hit, whichever is first). Each caller's
   * promise resolves with the broker-assigned offset for their
   * specific record once the batch acks.
   *
   * Default: 0 (linger disabled — each `publish` is its own
   * round trip). Typical production value: 5–20 ms.
   */
  readonly lingerMs?: number;

  /**
   * Maximum records allowed to accumulate in a single linger
   * batch before forcing an early flush. Default 1024. Ignored
   * when `lingerMs` is 0.
   */
  readonly lingerMaxRecords?: number;
}

/**
 * The full set of knobs for `Client.createTopic`. All fields
 * default to broker-side defaults when omitted:
 *
 * - `partitionCount` defaults to 1
 * - `retentionMs = 0n` means use the broker default
 * - `segmentBytes = 0n` means use the broker default
 * - `compacted` defaults to false
 */
export interface TopicSpec {
  readonly name: string;
  readonly partitionCount?: number;
  readonly retentionMs?: bigint;
  readonly segmentBytes?: bigint;
  readonly compacted?: boolean;
}

/**
 * Convenience input for `Client.publish`. Accepts friendlier types
 * (string | Uint8Array for payloads, number | bigint for timestamps)
 * than the strict `Record` interface does and converts them.
 */
export interface PublishInput {
  readonly key?: Uint8Array | string | null;
  readonly value?: Uint8Array | string | null;
  readonly timestampMs?: bigint | number | null;
  readonly headers?: readonly Header[];
  /**
   * Explicit partition index. Omit to let the client's
   * Partitioner pick (FNV-1a over the key by default).
   */
  readonly partition?: number;
}

/**
 * The result of a successful publish — the authoritative broker-
 * assigned offset plus the partition the record landed on.
 */
export interface PublishResult extends PartitionRef {
  readonly offset: bigint;
}

/**
 * Options for a bounded synchronous fetch. `fromOffset` is the
 * only required field; the broker defaults every other knob.
 */
export interface FetchOptions {
  readonly fromOffset: bigint;
  /** Max records the broker will return in one response. Default 32. */
  readonly maxRecords?: number;
  /**
   * How long the broker is allowed to wait for more records at the
   * tail before replying. Default 500 ms — long enough to coalesce
   * small bursts, short enough that a stalled consumer notices.
   */
  readonly maxWaitMs?: number;
  /** Codec the client is willing to accept. Default: `None`. */
  readonly acceptCodec?: Codec;
}

/**
 * Successful fetch result — a batch of records sitting at
 * consecutive offsets starting from the response's first record's
 * offset. Empty `records` signals "nothing new within maxWaitMs"
 * rather than an error.
 */
export interface FetchResult extends PartitionRef {
  readonly codec: Codec;
  readonly records: readonly WireRecord[];
}

/**
 * Successful batched publish — all records in the batch land
 * contiguously starting at `baseOffset`. Record i landed at
 * `baseOffset + i`.
 */
export interface PublishBatchResult extends PartitionRef {
  readonly baseOffset: bigint;
  readonly count: number;
}

/**
 * Options for `Client.subscribe` — a long-running consumer loop
 * built on top of `fetch`. Yields each record as it becomes
 * available; stops when the `signal` aborts or when
 * `stopAtHighWater` is set and the broker reports an empty tail.
 */
export interface SubscribeOptions {
  readonly fromOffset: bigint;
  /** Records per inner fetch call. Default 32. */
  readonly batchSize?: number;
  /** Long-poll wait budget per fetch. Default 1000 ms. */
  readonly maxWaitMs?: number;
  /**
   * Stop the iterator when the broker returns an empty batch
   * (i.e. caught up to the high-water mark). Default `false` —
   * the iterator keeps long-polling until the signal aborts.
   */
  readonly stopAtHighWater?: boolean;
  /**
   * Abort the loop cleanly. The iterator's next `.next()` call
   * resolves with `{ done: true }` after the in-flight fetch
   * returns. When omitted, the loop runs until the broker
   * returns an error or the caller `break`s / `return`s.
   */
  readonly signal?: AbortSignal;
  /**
   * Codec the client is willing to accept on each fetch. Default
   * `Codec.None`. Pass `Codec.LZ4` to let the broker LZ4-compress
   * the response body — the SDK transparently decompresses before
   * yielding records.
   */
  readonly acceptCodec?: Codec;
}

/**
 * High-level client over a Holocron broker. Not safe for shared
 * concurrent use across topic/partition boundaries that need
 * ordering — each `Client` owns one transport with strict
 * request/response serialisation, which is the correct shape for
 * single-threaded-caller workloads. Multi-producer pools wrap
 * several `Client` instances.
 */
/**
 * One in-flight record waiting on a linger batch.
 */
interface PendingPublish {
  readonly record: WireRecord;
  readonly resolve: (r: PublishResult) => void;
  readonly reject: (e: unknown) => void;
}

/**
 * Per-partition linger state. Records accumulate here until the
 * window elapses (or the max-records cap is hit), then flush as
 * one `publishBatch`.
 */
interface LingerBatch {
  readonly topic: string;
  readonly partition: number;
  readonly pending: PendingPublish[];
  timer: NodeJS.Timeout | null;
}

export class Client {
  private readonly partitionCountCache = new Map<string, number>();
  /**
   * Per-partition idempotency sequence counters. Key format is
   * `topic#partition`. Only populated when the client was
   * constructed with `idempotent: true`.
   */
  private readonly idempSeqs = new Map<string, bigint>();
  /** Per-(topic, partition) linger buffers. */
  private readonly linger = new Map<string, LingerBatch>();

  private constructor(
    private readonly transport: Transport,
    private readonly partitioner: Partitioner,
    private readonly producerID: string | null,
    private readonly lingerMs: number,
    private readonly lingerMaxRecords: number,
  ) {}

  /**
   * Dial a broker and return a ready `Client`. Runs the handshake
   * before returning; rejects (and closes the socket) on handshake
   * failure or connect timeout.
   *
   * Transport selection:
   * - `tls` present → `connectTls` (secure channel, `tls.connect`)
   * - `tls` absent → `connectTcp` (plain TCP)
   */
  static async connect(opts: ClientOptions): Promise<Client> {
    const transport = opts.tls !== undefined ? await connectTls(opts) : await connectTcp(opts);
    const producerID = opts.idempotent === true ? newProducerID() : null;
    return new Client(
      transport,
      opts.partitioner ?? new DefaultPartitioner(),
      producerID,
      opts.lingerMs ?? 0,
      opts.lingerMaxRecords ?? 1024,
    );
  }

  /**
   * Publish one record to a topic. If `input.partition` is set, the
   * record lands there unconditionally; otherwise the Partitioner
   * picks based on the key (FNV-1a 32-bit) or round-robin for
   * keyless records.
   *
   * Returns the `{ topic, partition, offset }` the broker assigned.
   */
  async publish(topic: string, input: PublishInput): Promise<PublishResult> {
    const key = toBytes(input.key);
    const value = toBytes(input.value);
    const headers = input.headers ?? [];
    const partition = input.partition ?? (await this.pickPartition(topic, key));
    const record: WireRecord = {
      offset: 0n,
      timestamp: toTimestamp(input.timestampMs),
      key,
      value,
      headers,
    };
    // Linger path: stage the record on the per-partition buffer
    // and return a promise that resolves when the eventual batch
    // acks. Idempotency stamping happens at flush time so every
    // partition's counter advances in batch order.
    if (this.lingerMs > 0) {
      return this.enqueueLinger(topic, partition, record);
    }

    const body = encodeProduceRequest({
      topic,
      partition,
      record: {
        ...record,
        headers: this.maybeStampHeaders(topic, partition, headers),
      },
    });
    const resp = await this.call({ op: OpCode.Produce, body });
    const { rest } = readStatus(resp.body);
    const { offset } = decodeProduceResponse(rest);
    return { topic, partition, offset };
  }

  /**
   * Append `record` to the per-partition linger buffer and
   * return a promise that resolves with the broker-assigned
   * offset once the buffer flushes. Arms the timer on first
   * enqueue; flushes immediately when the buffer hits the
   * `lingerMaxRecords` cap.
   */
  private enqueueLinger(
    topic: string,
    partition: number,
    record: WireRecord,
  ): Promise<PublishResult> {
    return new Promise<PublishResult>((resolve, reject) => {
      const key = `${topic}#${partition}`;
      let batch = this.linger.get(key);
      if (batch === undefined) {
        batch = { topic, partition, pending: [], timer: null };
        this.linger.set(key, batch);
      }
      batch.pending.push({ record, resolve, reject });
      if (batch.pending.length >= this.lingerMaxRecords) {
        void this.flushLingerNow(key);
        return;
      }
      if (batch.timer === null) {
        batch.timer = setTimeout(() => {
          void this.flushLingerNow(key);
        }, this.lingerMs);
      }
    });
  }

  /** Flush the linger buffer for `key` immediately. Returns a
   * promise that resolves once the batch has been acked (or
   * rejected), so callers can serialise shutdown against it. */
  private flushLingerNow(key: string): Promise<void> {
    const batch = this.linger.get(key);
    if (batch === undefined || batch.pending.length === 0) {
      return Promise.resolve();
    }
    this.linger.delete(key);
    if (batch.timer !== null) {
      clearTimeout(batch.timer);
    }
    return this.flushLingerBatch(batch);
  }

  private async flushLingerBatch(batch: LingerBatch): Promise<void> {
    const pending = batch.pending;
    const records: WireRecord[] = pending.map((p) => ({
      ...p.record,
      headers: this.maybeStampHeaders(batch.topic, batch.partition, p.record.headers),
    }));
    try {
      const body = encodeProduceBatchRequest({
        topic: batch.topic,
        partition: batch.partition,
        codec: Codec.None,
        records,
      });
      const resp = await this.call({ op: OpCode.ProduceBatch, body });
      const { rest } = readStatus(resp.body);
      const { baseOffset } = decodeProduceBatchResponse(rest);
      for (let i = 0; i < pending.length; i++) {
        const entry = pending[i];
        if (entry === undefined) {
          continue;
        }
        entry.resolve({
          topic: batch.topic,
          partition: batch.partition,
          offset: baseOffset + BigInt(i),
        });
      }
    } catch (err) {
      for (const entry of pending) {
        entry.reject(err);
      }
    }
  }

  /**
   * Append many records to a single partition in one round trip.
   * All records land contiguously starting at the returned
   * `baseOffset`; record i lands at `baseOffset + i`. If
   * `partition` is omitted, the Partitioner picks one from the
   * first record's key (keyed) or round-robin (keyless). A batch
   * MUST target exactly one partition — mixed-partition batches
   * are not supported by the wire v1 contract.
   */
  async publishBatch(
    topic: string,
    inputs: readonly PublishInput[],
    partition?: number,
  ): Promise<PublishBatchResult> {
    if (inputs.length === 0) {
      throw new Error("publishBatch: empty inputs");
    }
    // Build keyed records first so partition selection can read
    // the first one's key, THEN stamp idempotency headers once we
    // know the partition (the sequence counter is per-partition).
    const base: WireRecord[] = inputs.map((input) => ({
      offset: 0n,
      timestamp: toTimestamp(input.timestampMs),
      key: toBytes(input.key),
      value: toBytes(input.value),
      headers: input.headers ?? [],
    }));
    let chosen = partition;
    if (chosen === undefined) {
      const firstKey = base[0]?.key ?? new Uint8Array(0);
      chosen = await this.pickPartition(topic, firstKey);
    }
    const records: WireRecord[] = base.map((rec) => ({
      ...rec,
      headers: this.maybeStampHeaders(topic, chosen, rec.headers),
    }));
    const body = encodeProduceBatchRequest({
      topic,
      partition: chosen,
      codec: Codec.None,
      records,
    });
    const resp = await this.call({ op: OpCode.ProduceBatch, body });
    const { rest } = readStatus(resp.body);
    const { baseOffset, count } = decodeProduceBatchResponse(rest);
    return { topic, partition: chosen, baseOffset, count };
  }

  /**
   * Long-running consumer loop over a single partition. Yields
   * each record in order; advances the internal position past
   * every record it emits so a caller that `break`s mid-loop can
   * resume from the next offset by passing their last-seen
   * offset + 1 to a fresh `subscribe` call.
   *
   * Call shape:
   *
   *     for await (const rec of client.subscribe("events", 0, {
   *       fromOffset: 0n,
   *     })) {
   *       handle(rec);
   *     }
   *
   * The iterator ignores empty fetch responses (idle tail) and
   * keeps long-polling until either (a) the AbortSignal fires,
   * (b) `stopAtHighWater: true` is set and the broker returns
   * zero records, or (c) the caller `break`s / `return`s.
   * Errors from the broker (typed `HolocronError` subclasses)
   * propagate out of `for await` as thrown exceptions.
   */
  async *subscribe(
    topic: string,
    partition: number,
    opts: SubscribeOptions,
  ): AsyncIterableIterator<WireRecord> {
    const batchSize = opts.batchSize ?? 32;
    const maxWaitMs = opts.maxWaitMs ?? 1000;
    let position = opts.fromOffset;
    while (true) {
      if (isAborted(opts.signal)) {
        return;
      }
      const result = await this.fetch(topic, partition, {
        fromOffset: position,
        maxRecords: batchSize,
        maxWaitMs,
        ...(opts.acceptCodec !== undefined ? { acceptCodec: opts.acceptCodec } : {}),
      });
      if (result.records.length === 0) {
        if (opts.stopAtHighWater === true) {
          return;
        }
        continue; // long-poll idle tail
      }
      for (const rec of result.records) {
        if (opts.signal?.aborted === true) {
          return;
        }
        yield rec;
        position = rec.offset + 1n;
      }
    }
  }

  /**
   * Bounded synchronous read from one partition. Empty
   * `result.records` means "nothing new within maxWaitMs" rather
   * than an error — this is how the broker signals an idle tail.
   * To consume a stream, call `fetch` in a loop, advancing
   * `fromOffset` past the last record you processed.
   */
  async fetch(topic: string, partition: number, opts: FetchOptions): Promise<FetchResult> {
    const body = encodeFetchRequest({
      topic,
      partition,
      fromOffset: opts.fromOffset,
      maxRecords: opts.maxRecords ?? 32,
      maxWaitMs: opts.maxWaitMs ?? 500,
      acceptCodec: opts.acceptCodec ?? Codec.None,
    });
    const resp = await this.call({ op: OpCode.Fetch, body });
    const { rest } = readStatus(resp.body);
    const { codec, records } = decodeFetchResponse(rest);
    return { topic, partition, codec, records };
  }

  /**
   * Partition count for a topic. Cached for the lifetime of this
   * `Client` because partition counts don't change under the wire-
   * v1 contract — a topic with N partitions keeps N partitions.
   */
  async metadata(topic: string): Promise<{ partitionCount: number }> {
    const cached = this.partitionCountCache.get(topic);
    if (cached !== undefined) {
      return { partitionCount: cached };
    }
    const body = encodeMetadataRequest({ topic });
    const resp = await this.call({ op: OpCode.Metadata, body });
    const { rest } = readStatus(resp.body);
    const { partitionCount } = decodeMetadataResponse(rest);
    this.partitionCountCache.set(topic, partitionCount);
    return { partitionCount };
  }

  /**
   * Current high-water offset for a partition — the next offset
   * the broker would assign. Consumers compare their position
   * against this to compute lag.
   */
  async highWater(topic: string, partition: number): Promise<bigint> {
    const body = encodeHighWaterRequest({ topic, partition });
    const resp = await this.call({ op: OpCode.HighWater, body });
    const { rest } = readStatus(resp.body);
    return decodeHighWaterResponse(rest).highWater;
  }

  /**
   * Join (or rejoin) a consumer group. Returns the broker-assigned
   * member ID, the current generation, and the partitions the broker
   * assigned to this member. Pass an empty `memberID` to request a
   * fresh identity; pass the ID from a previous `JoinGroupResponse`
   * when rejoining after a rebalance signal.
   *
   * This is the low-level op — a higher-level facade with an
   * automatic heartbeat loop ships in a follow-up slice.
   */
  async joinGroup(args: {
    readonly group: string;
    readonly memberID?: string;
    readonly topics: readonly string[];
  }): Promise<JoinGroupResponse> {
    const body = encodeJoinGroupRequest({
      group: args.group,
      memberID: args.memberID ?? "",
      topics: args.topics,
    });
    const resp = await this.call({ op: OpCode.JoinGroup, body });
    const { rest } = readStatus(resp.body);
    return decodeJoinGroupResponse(rest);
  }

  /**
   * Report liveness for a group member and detect rebalances.
   * `maxWaitMs > 0` turns the call into a long-poll — the broker
   * holds the response until a rebalance is needed or the deadline
   * elapses. `maxWaitMs === 0` (the default) returns immediately.
   * On `rebalanceNeeded === true`, call `joinGroup` again with the
   * same `memberID` to pick up the new assignments.
   */
  async heartbeat(args: {
    readonly group: string;
    readonly memberID: string;
    readonly generation: number;
    readonly maxWaitMs?: number;
  }): Promise<HeartbeatResponse> {
    const body = encodeHeartbeatRequest({
      group: args.group,
      memberID: args.memberID,
      generation: args.generation,
      maxWaitMs: args.maxWaitMs ?? 0,
    });
    const resp = await this.call({ op: OpCode.Heartbeat, body });
    const { rest } = readStatus(resp.body);
    return decodeHeartbeatResponse(rest);
  }

  /**
   * Deregister a member from a group. Clean-shutdown path —
   * without this call the broker waits for the session-expiry
   * deadline before reassigning this member's partitions, which
   * stalls other members in the group.
   */
  async leaveGroup(args: {
    readonly group: string;
    readonly memberID: string;
  }): Promise<void> {
    const body = encodeLeaveGroupRequest(args);
    const resp = await this.call({ op: OpCode.LeaveGroup, body });
    // Response is just a status byte.
    readStatus(resp.body);
  }

  /**
   * Persist a consumer-group offset. After a successful commit,
   * a subsequent process restart can resume reading from
   * `offset + 1` on this `(group, topic, partition)` triple.
   *
   * Caller is responsible for picking the right offset — usually
   * the offset of the last fully-processed record plus one. The
   * broker does not inspect the offset's validity against the
   * log; stale or future offsets are accepted as-is.
   */
  async commit(args: {
    readonly group: string;
    readonly topic: string;
    readonly partition: number;
    readonly offset: bigint;
  }): Promise<void> {
    const body = encodeCommitRequest(args);
    const resp = await this.call({ op: OpCode.Commit, body });
    // Response is just a status byte — readStatus throws on non-OK.
    readStatus(resp.body);
  }

  /**
   * Register a new topic with the broker. Returns on success;
   * throws a typed `TopicExistsError` (or other mapped status) on
   * failure.
   */
  async createTopic(spec: TopicSpec): Promise<void> {
    const req: CreateTopicRequest = {
      name: spec.name,
      partitionCount: spec.partitionCount ?? 1,
      retentionMs: spec.retentionMs ?? 0n,
      segmentBytes: spec.segmentBytes ?? 0n,
      compacted: spec.compacted ?? false,
    };
    const body = encodeCreateTopicRequest(req);
    const resp = await this.call({ op: OpCode.CreateTopic, body });
    // Response is just a status byte — readStatus throws on non-OK.
    readStatus(resp.body);
  }

  /**
   * Remove a topic and every record on it. Irreversible. Returns
   * on success; throws a typed `UnknownTopicError` when the topic
   * does not exist, `UnauthorizedError` / `ForbiddenError` on
   * principal-scoped failures.
   */
  async deleteTopic(name: string): Promise<void> {
    const body = encodeDeleteTopicRequest({ name });
    const resp = await this.call({ op: OpCode.DeleteTopic, body });
    readStatus(resp.body);
  }

  /**
   * Change a topic's retention and segment-size settings without
   * recreating it. `partitionCount` is intentionally not modifiable —
   * the broker would break per-partition ordering invariants for
   * already-produced records if it changed. Pass `retentionMs: 0n`
   * or `segmentBytes: 0n` to revert that knob to the broker's
   * default. Throws the mapped typed exception on an unknown topic
   * or principal-scoped failures.
   */
  async updateTopicConfig(spec: {
    name: string;
    retentionMs: bigint;
    segmentBytes: bigint;
  }): Promise<void> {
    const body = encodeUpdateTopicConfigRequest(spec);
    const resp = await this.call({ op: OpCode.UpdateTopicConfig, body });
    readStatus(resp.body);
  }

  /**
   * Ask the broker for its Raft leader view. Returns the responding
   * broker's `nodeID`, whether it currently holds leadership, and
   * the leader it last observed (`leaderID` + `leaderAddr` — both
   * may be empty during an election or when the broker is not part
   * of a cluster). Each broker answers from its own perspective —
   * hitting different brokers can produce different views during
   * elections.
   */
  async clusterStatus(): Promise<ClusterStatusResponse> {
    const body = encodeClusterStatusRequest();
    const resp = await this.call({ op: OpCode.ClusterStatus, body });
    const { rest } = readStatus(resp.body);
    return decodeClusterStatusResponse(rest);
  }

  /**
   * Fetch the current Raft voter roster. Returns an id + address
   * tuple per voter. Any broker can serve this — the call is
   * routed locally. Pair with `clusterStatus` to see both the
   * roster and who the respondent thinks the leader is.
   */
  async clusterMembers(): Promise<readonly ClusterMember[]> {
    const body = encodeClusterMembersRequest();
    const resp = await this.call({ op: OpCode.ClusterMembers, body });
    const { rest } = readStatus(resp.body);
    return decodeClusterMembersResponse(rest).members;
  }

  /**
   * Leader-only — ask the leader to admit `(id, addr)` as a Raft
   * voter. Throws `NotLeaderError` if dialled against a follower
   * (the caller can then redirect via `clusterStatus`'s
   * `leaderAddr`).
   */
  async addVoter(id: string, addr: string): Promise<void> {
    const body = encodeAddVoterRequest({ id, addr });
    const resp = await this.call({ op: OpCode.AddVoter, body });
    readStatus(resp.body);
  }

  /**
   * Leader-only — ask the leader to evict the named voter from
   * the Raft config. Throws `NotLeaderError` if dialled against a
   * follower.
   */
  async removeVoter(id: string): Promise<void> {
    const body = encodeRemoveVoterRequest({ id });
    const resp = await this.call({ op: OpCode.RemoveVoter, body });
    readStatus(resp.body);
  }

  /**
   * Enumerate the on-disk segment manifest for `(topic, partition)`.
   * Segments are returned in ascending base-offset order; the
   * highest-base entry is the broker's currently active segment.
   * Each entry carries the \`.log\` / \`.idx\` sizes captured under the
   * partition mutex, so backup / mirror tools can read a
   * self-consistent prefix bounded by those sizes.
   */
  async listSegments(topic: string, partition: number): Promise<readonly SegmentInfo[]> {
    const body = encodeListSegmentsRequest({ topic, partition });
    const resp = await this.call({ op: OpCode.ListSegments, body });
    const { rest } = readStatus(resp.body);
    return decodeListSegmentsResponse(rest).segments;
  }

  /**
   * Read a byte range from one segment file. Pair `base` + `kind`
   * to address the file; `(offset, maxBytes)` bounds the read.
   * Returns up to `maxBytes`; a short response signals end-of-file
   * at the segment's listed size (what `listSegments` reported).
   * Used by backup / mirror tools to pull segment contents in
   * self-consistent chunks.
   */
  async fetchSegmentChunk(req: {
    topic: string;
    partition: number;
    base: bigint;
    kind: SegmentKind;
    offset: bigint;
    maxBytes: number;
  }): Promise<Uint8Array> {
    const body = encodeFetchSegmentChunkRequest(req);
    const resp = await this.call({ op: OpCode.FetchSegmentChunk, body });
    const { rest } = readStatus(resp.body);
    return decodeFetchSegmentChunkResponse(rest).bytes;
  }

  /**
   * List every topic the broker knows about. Returns each topic's
   * full `TopicConfig` (name, partition count, retention, segment
   * size, account). Order is unspecified. The caller sees only
   * topics its principal is allowed to see — operator principals
   * (empty account) see every topic; tenant principals see their
   * own topics plus unowned topics.
   */
  async listTopics(): Promise<readonly TopicConfig[]> {
    const body = encodeListTopicsRequest();
    const resp = await this.call({ op: OpCode.ListTopics, body });
    const { rest } = readStatus(resp.body);
    return decodeListTopicsResponse(rest).topics;
  }

  /**
   * List every consumer group the broker's group manager knows
   * about. Each `GroupSummary` carries the current generation,
   * live member count, and subscription list. Order is
   * unspecified. Use for operator-style observability — the
   * group-coordination flow itself goes through `joinGroup` /
   * `heartbeat` / `leaveGroup`.
   */
  async listGroups(): Promise<readonly GroupSummary[]> {
    const body = encodeListGroupsRequest();
    const resp = await this.call({ op: OpCode.ListGroups, body });
    const { rest } = readStatus(resp.body);
    return decodeListGroupsResponse(rest).groups;
  }

  /**
   * Full detail for one consumer group — name, current generation,
   * subscription, and each member's assigned partitions. Throws
   * the mapped typed exception when the group does not exist.
   */
  async describeGroup(group: string): Promise<DescribeGroupResponse> {
    const body = encodeDescribeGroupRequest({ group });
    const resp = await this.call({ op: OpCode.DescribeGroup, body });
    const { rest } = readStatus(resp.body);
    return decodeDescribeGroupResponse(rest);
  }

  /**
   * Drop a consumer group from the broker's registry. Irreversible
   * — the group's committed offsets, member registry, and
   * assignments are discarded. Throws the mapped typed exception
   * on principal-scoped failures.
   */
  async deleteGroup(group: string): Promise<void> {
    const body = encodeDeleteGroupRequest({ group });
    const resp = await this.call({ op: OpCode.DeleteGroup, body });
    readStatus(resp.body);
  }

  /**
   * Enumerate a consumer group's committed cursor across every
   * (topic, partition) it has touched. Each entry also carries
   * the partition's current high-water, so operators can derive
   * lag = `highWater - committed` without a second round-trip.
   * `committed === -1n` (NoOffset) means the partition was
   * assigned but never committed.
   */
  async listGroupOffsets(group: string): Promise<readonly GroupOffsetEntry[]> {
    const body = encodeListGroupOffsetsRequest({ group });
    const resp = await this.call({ op: OpCode.ListGroupOffsets, body });
    const { rest } = readStatus(resp.body);
    return decodeListGroupOffsetsResponse(rest).entries;
  }

  /**
   * Flush every pending linger batch and close the underlying
   * transport. Idempotent. Pending publishes whose flush
   * succeeds resolve normally; any that hit a transport error
   * reject with the mapped typed exception.
   */
  async close(): Promise<void> {
    // Snapshot keys because flushLingerNow mutates the map.
    const keys = Array.from(this.linger.keys());
    await Promise.all(keys.map((k) => this.flushLingerNow(k)));
    await this.transport.close();
  }

  // --------------------------------------------------------------------------
  // Internal
  // --------------------------------------------------------------------------

  private async pickPartition(topic: string, key: Uint8Array): Promise<number> {
    const { partitionCount } = await this.metadata(topic);
    return this.partitioner.partition(key, partitionCount);
  }

  private async call(req: Frame): Promise<Frame> {
    return this.transport.request(req);
  }

  /**
   * If idempotent mode is on, append the two broker-dedup headers
   * to `headers` and advance the per-partition sequence counter.
   * Returns the headers unchanged when idempotent mode is off.
   */
  private maybeStampHeaders(
    topic: string,
    partition: number,
    headers: readonly Header[],
  ): readonly Header[] {
    if (this.producerID === null) {
      return headers;
    }
    const key = `${topic}#${partition}`;
    const seq = this.idempSeqs.get(key) ?? 0n;
    this.idempSeqs.set(key, seq + 1n);
    return stampIdempotencyHeaders(headers, this.producerID, seq);
  }

  /** True when this client stamps idempotency headers. */
  get isIdempotent(): boolean {
    return this.producerID !== null;
  }
}

// ----------------------------------------------------------------------------
// Local helpers
// ----------------------------------------------------------------------------

const EMPTY = new Uint8Array(0);

function toBytes(v: Uint8Array | string | null | undefined): Uint8Array {
  if (v === null || v === undefined) {
    return EMPTY;
  }
  if (typeof v === "string") {
    return new TextEncoder().encode(v);
  }
  return v;
}

function toTimestamp(v: bigint | number | null | undefined): bigint {
  if (v === null || v === undefined) {
    return 0n; // broker will stamp its own
  }
  return BigInt(v);
}

/**
 * Checked abort read — separate from the inline `signal.aborted`
 * so TypeScript doesn't narrow the field to `false | undefined`
 * after the first check in the same scope. A fresh function call
 * re-reads the field, which is what the semantics of AbortSignal
 * require anyway (it can flip asynchronously during `await`s).
 */
function isAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted ?? false;
}

// Re-export Record for callers that want the strict shape.
export type { Record };
