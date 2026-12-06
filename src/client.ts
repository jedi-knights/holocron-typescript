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

import { DefaultPartitioner, type Partitioner } from "./partitioner.js";
import type { Header, PartitionRef, Record } from "./record.js";
import { type TcpTransportOptions, type Transport, connectTcp } from "./transport.js";
import {
  type CreateTopicRequest,
  type Frame,
  OpCode,
  decodeHighWaterResponse,
  decodeMetadataResponse,
  decodeProduceResponse,
  encodeCreateTopicRequest,
  encodeHighWaterRequest,
  encodeMetadataRequest,
  encodeProduceRequest,
  readStatus,
} from "./wire.js";

/**
 * Options for `Client.connect`. Everything a caller needs to dial
 * a broker and start publishing. `partitioner` defaults to
 * `DefaultPartitioner` (FNV-1a 32-bit over the record key, Go-
 * compatible).
 */
export interface ClientOptions extends TcpTransportOptions {
  readonly partitioner?: Partitioner;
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
 * High-level client over a Holocron broker. Not safe for shared
 * concurrent use across topic/partition boundaries that need
 * ordering — each `Client` owns one transport with strict
 * request/response serialisation, which is the correct shape for
 * single-threaded-caller workloads. Multi-producer pools wrap
 * several `Client` instances.
 */
export class Client {
  private readonly partitionCountCache = new Map<string, number>();

  private constructor(
    private readonly transport: Transport,
    private readonly partitioner: Partitioner,
  ) {}

  /**
   * Dial a broker and return a ready `Client`. Runs the handshake
   * before returning; rejects (and closes the socket) on handshake
   * failure or connect timeout.
   */
  static async connect(opts: ClientOptions): Promise<Client> {
    const transport = await connectTcp(opts);
    return new Client(transport, opts.partitioner ?? new DefaultPartitioner());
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

    const body = encodeProduceRequest({
      topic,
      partition,
      record: {
        offset: 0n,
        timestamp: toTimestamp(input.timestampMs),
        key,
        value,
        headers,
      },
    });
    const resp = await this.call({ op: OpCode.Produce, body });
    const { rest } = readStatus(resp.body);
    const { offset } = decodeProduceResponse(rest);
    return { topic, partition, offset };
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

  /** Close the underlying transport. Idempotent. */
  async close(): Promise<void> {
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

// Re-export Record for callers that want the strict shape.
export type { Record };
