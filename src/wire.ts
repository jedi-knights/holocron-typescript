/**
 * Wire-protocol encoder and decoder.
 *
 * Byte-for-byte compatible with the Holocron wire v1 contract
 * documented at
 * https://github.com/jedi-knights/holocron/blob/main/docs/wire-v1.md
 * and pinned by the fixture file at
 * `test/fixtures/wire-v1-fixtures.json`.
 *
 * Frame layout (wire v1):
 *
 *     +--------+---------------------+--------------+
 *     | opcode |  body length (u32)  |  body bytes  |
 *     |  u8    |   big-endian        |              |
 *     +--------+---------------------+--------------+
 *
 * This module intentionally lives at the byte layer; opcode-
 * specific types (HandshakeRequest, HandshakeResponse, …) are
 * standalone encode/decode functions below. New opcodes land as
 * additional encode/decode pairs with their own fixture tests —
 * the per-fixture conformance suite will catch any layout drift
 * byte-for-byte.
 */

import { crc32c } from "./crc32c.js";
import {
  ForbiddenError,
  type HolocronError,
  InternalError,
  InvalidPartitionError,
  InvalidRequestError,
  NotLeaderError,
  ProtocolError,
  RateLimitedError,
  RebalanceNeededError,
  TopicExistsError,
  UnauthorizedError,
  UnknownMemberError,
  UnknownTopicError,
  VersionMismatchError,
} from "./errors.js";
import { decodeLz4Block } from "./lz4.js";

/**
 * Current WireVersion byte the client advertises in HandshakeRequest.
 * See `docs/wire-v1-fixtures.json#wire_version` in the main repo.
 */
export const WIRE_VERSION = 12;

/** Default maximum frame body length matching the broker default. */
export const MAX_FRAME_BYTES = 32 * 1024 * 1024;

/** Opcodes frozen by wire v1. Values mirror the Go `proto.OpCode`. */
export const OpCode = {
  Produce: 0x01,
  Fetch: 0x02,
  Metadata: 0x03,
  CreateTopic: 0x04,
  Commit: 0x05,
  Handshake: 0x06,
  JoinGroup: 0x07,
  Heartbeat: 0x08,
  LeaveGroup: 0x09,
  Sync: 0x0a,
  ProduceBatch: 0x0b,
  HighWater: 0x0c,
  ClusterMembers: 0x0d,
  AddVoter: 0x0e,
  RemoveVoter: 0x0f,
  ListSegments: 0x10,
  FetchSegmentChunk: 0x11,
  DeleteTopic: 0x12,
  ListTopics: 0x13,
  ListGroups: 0x14,
  DescribeGroup: 0x15,
  ClusterStatus: 0x16,
  UpdateTopicConfig: 0x17,
  ListGroupOffsets: 0x18,
  DeleteGroup: 0x19,
} as const;
export type OpCode = (typeof OpCode)[keyof typeof OpCode];

/** Response status byte. Values mirror the Go `proto.Status`. */
export const Status = {
  OK: 0x00,
  UnknownTopic: 0x10,
  InvalidPartition: 0x11,
  InvalidRequest: 0x12,
  TopicExists: 0x13,
  VersionMismatch: 0x20,
  UnknownMember: 0x30,
  RebalanceNeeded: 0x31,
  NotLeader: 0x40,
  Unauthorized: 0x50,
  Forbidden: 0x51,
  RateLimited: 0x60,
  Internal: 0xff,
} as const;
export type Status = (typeof Status)[keyof typeof Status];

/** Credential kinds in HandshakeRequest. */
export const CredentialKind = {
  None: 0x00,
  APIKey: 0x01,
  JWT: 0x02,
} as const;
export type CredentialKind = (typeof CredentialKind)[keyof typeof CredentialKind];

/** One request or response frame on the wire. */
export interface Frame {
  readonly op: OpCode;
  readonly body: Uint8Array;
}

// ----------------------------------------------------------------------------
// Frame encode / decode
// ----------------------------------------------------------------------------

/**
 * Serialize `frame` to its 5-byte envelope plus body. Guards the
 * body length against the configured ceiling so the caller gets a
 * typed error before anything touches a socket.
 */
export function encodeFrame(frame: Frame): Uint8Array {
  if (frame.body.length > MAX_FRAME_BYTES) {
    throw new ProtocolError(
      `frame body ${frame.body.length} exceeds MAX_FRAME_BYTES ${MAX_FRAME_BYTES}`,
    );
  }
  const out = new Uint8Array(5 + frame.body.length);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  view.setUint8(0, frame.op);
  view.setUint32(1, frame.body.length, false);
  out.set(frame.body, 5);
  return out;
}

/**
 * Parse a single frame off the head of `chunk`. Returns `null` if
 * the chunk is short of a full frame — the caller accumulates more
 * bytes and retries. Throws `ProtocolError` on malformed envelopes.
 */
export function decodeFrame(chunk: Uint8Array): { frame: Frame; consumed: number } | null {
  if (chunk.length < 5) {
    return null;
  }
  const view = new DataView(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  const op = view.getUint8(0) as OpCode;
  const bodyLen = view.getUint32(1, false);
  if (bodyLen > MAX_FRAME_BYTES) {
    throw new ProtocolError(`frame body ${bodyLen} exceeds MAX_FRAME_BYTES ${MAX_FRAME_BYTES}`);
  }
  if (chunk.length < 5 + bodyLen) {
    return null;
  }
  const body = chunk.slice(5, 5 + bodyLen);
  return { frame: { op, body }, consumed: 5 + bodyLen };
}

/**
 * Peel the 1-byte status prefix off a response body. Returns the
 * remaining payload on success; throws the mapped typed exception
 * on any non-OK status.
 */
export function readStatus(body: Uint8Array): { status: Status; rest: Uint8Array } {
  if (body.length < 1) {
    throw new ProtocolError("response body missing status byte");
  }
  const status = body[0] as Status;
  const rest = body.subarray(1);
  if (status === Status.OK) {
    return { status, rest };
  }
  // Non-OK responses carry a u16-length-prefixed UTF-8 reason.
  const reason = new Reader(rest).readShortString();
  throw statusToError(status, reason);
}

function statusToError(status: Status, reason: string): HolocronError {
  switch (status) {
    case Status.UnknownTopic:
      return new UnknownTopicError(reason);
    case Status.InvalidPartition:
      return new InvalidPartitionError(reason);
    case Status.InvalidRequest:
      return new InvalidRequestError(reason);
    case Status.TopicExists:
      return new TopicExistsError(reason);
    case Status.VersionMismatch:
      return new VersionMismatchError(reason);
    case Status.UnknownMember:
      return new UnknownMemberError(reason);
    case Status.RebalanceNeeded:
      return new RebalanceNeededError(reason);
    case Status.NotLeader:
      return new NotLeaderError(reason);
    case Status.Unauthorized:
      return new UnauthorizedError(reason);
    case Status.Forbidden:
      return new ForbiddenError(reason);
    case Status.RateLimited:
      return new RateLimitedError(reason);
    case Status.Internal:
      return new InternalError(reason);
    default:
      return new ProtocolError(`unknown status 0x${status.toString(16)}: ${reason}`);
  }
}

// ----------------------------------------------------------------------------
// Primitive encoders / decoders
// ----------------------------------------------------------------------------

/**
 * Minimal buffer writer. Starts with a 256-byte backing array and
 * grows by doubling.
 */
export class Writer {
  private buf: Uint8Array = new Uint8Array(256);
  private view: DataView = new DataView(this.buf.buffer);
  private off = 0;

  get length(): number {
    return this.off;
  }

  /** Copy the written bytes into a freshly-allocated `Uint8Array`. */
  toBytes(): Uint8Array {
    return this.buf.slice(0, this.off);
  }

  writeUint8(v: number): void {
    this.ensure(1);
    this.view.setUint8(this.off, v);
    this.off += 1;
  }

  writeUint16(v: number): void {
    this.ensure(2);
    this.view.setUint16(this.off, v, false);
    this.off += 2;
  }

  writeUint32(v: number): void {
    this.ensure(4);
    this.view.setUint32(this.off, v, false);
    this.off += 4;
  }

  writeInt64(v: bigint): void {
    this.ensure(8);
    this.view.setBigInt64(this.off, v, false);
    this.off += 8;
  }

  writeBytes(v: Uint8Array): void {
    this.ensure(v.length);
    this.buf.set(v, this.off);
    this.off += v.length;
  }

  /** u16-length-prefixed UTF-8 string. */
  writeShortString(v: string): void {
    const bytes = new TextEncoder().encode(v);
    if (bytes.length > 0xffff) {
      throw new ProtocolError(`short string length ${bytes.length} exceeds 0xFFFF`);
    }
    this.writeUint16(bytes.length);
    this.writeBytes(bytes);
  }

  /** u32-length-prefixed opaque bytes. */
  writeLongBytes(v: Uint8Array): void {
    this.writeUint32(v.length);
    this.writeBytes(v);
  }

  /** u32-length-prefixed UTF-8 string. Holocron wire v1 uses this
   * for topic names, consumer-group IDs, and other identifiers
   * that may exceed the 0xFFFF ceiling of writeShortString. */
  writeLongString(v: string): void {
    this.writeLongBytes(new TextEncoder().encode(v));
  }

  private ensure(n: number): void {
    if (this.off + n <= this.buf.length) {
      return;
    }
    let cap = this.buf.length * 2;
    while (this.off + n > cap) {
      cap *= 2;
    }
    const next = new Uint8Array(cap);
    next.set(this.buf.subarray(0, this.off));
    this.buf = next;
    this.view = new DataView(this.buf.buffer);
  }
}

/** Streaming reader; tracks offset into a shared Uint8Array. */
export class Reader {
  private readonly view: DataView;
  private off = 0;

  constructor(private readonly buf: Uint8Array) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  get remaining(): number {
    return this.buf.length - this.off;
  }

  readUint8(): number {
    this.need(1);
    const v = this.view.getUint8(this.off);
    this.off += 1;
    return v;
  }

  readUint16(): number {
    this.need(2);
    const v = this.view.getUint16(this.off, false);
    this.off += 2;
    return v;
  }

  readUint32(): number {
    this.need(4);
    const v = this.view.getUint32(this.off, false);
    this.off += 4;
    return v;
  }

  readInt64(): bigint {
    this.need(8);
    const v = this.view.getBigInt64(this.off, false);
    this.off += 8;
    return v;
  }

  readBytes(n: number): Uint8Array {
    this.need(n);
    const v = this.buf.subarray(this.off, this.off + n);
    this.off += n;
    return v;
  }

  readShortString(): string {
    const len = this.readUint16();
    const bytes = this.readBytes(len);
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  }

  readLongBytes(): Uint8Array {
    const len = this.readUint32();
    return this.readBytes(len);
  }

  /** u32-length-prefixed UTF-8 string. */
  readLongString(): string {
    const bytes = this.readLongBytes();
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  }

  private need(n: number): void {
    if (this.off + n > this.buf.length) {
      throw new ProtocolError(
        `read past end: need ${n} bytes at offset ${this.off}, have ${this.buf.length}`,
      );
    }
  }
}

// ----------------------------------------------------------------------------
// HandshakeRequest / HandshakeResponse
// ----------------------------------------------------------------------------

/**
 * The client's first frame on a session. Credential bytes are
 * opaque to the client; the broker interprets them per `kind`.
 */
export interface HandshakeRequest {
  readonly version: number;
  readonly kind: CredentialKind;
  readonly credential: Uint8Array;
}

/**
 * Broker's reply to HandshakeRequest. `status === Status.OK`
 * means the handshake succeeded and `message` is empty.
 */
export interface HandshakeResponse {
  readonly status: Status;
  readonly message: string;
}

/** Encode a HandshakeRequest body. Does NOT wrap in a frame. */
export function encodeHandshakeRequest(req: HandshakeRequest): Uint8Array {
  const w = new Writer();
  w.writeUint8(req.version);
  w.writeUint8(req.kind);
  w.writeLongBytes(req.credential);
  return w.toBytes();
}

export function decodeHandshakeRequest(body: Uint8Array): HandshakeRequest {
  const r = new Reader(body);
  const version = r.readUint8();
  const kind = r.readUint8() as CredentialKind;
  const credential = r.readLongBytes().slice();
  return { version, kind, credential };
}

/** Encode a HandshakeResponse body. Does NOT wrap in a frame. */
export function encodeHandshakeResponse(resp: HandshakeResponse): Uint8Array {
  const w = new Writer();
  w.writeUint8(resp.status);
  w.writeShortString(resp.message);
  return w.toBytes();
}

export function decodeHandshakeResponse(body: Uint8Array): HandshakeResponse {
  const r = new Reader(body);
  const status = r.readUint8() as Status;
  const message = r.readShortString();
  return { status, message };
}

// ----------------------------------------------------------------------------
// Record encode / decode (used inside ProduceRequest + FetchResponse)
// ----------------------------------------------------------------------------

/**
 * Wire v1 record layout, pinned against the fixture file:
 *
 *   offset        i64 (big-endian)
 *   timestamp     i64 (big-endian) — Unix milliseconds
 *   key           u32-length-prefixed opaque bytes
 *   value         u32-length-prefixed opaque bytes
 *   header count  u32 (big-endian)
 *   repeated:
 *     header key    u32-length-prefixed UTF-8
 *     header value  u32-length-prefixed opaque bytes
 *
 * On a ProduceRequest, the client always sets `offset = 0n` — the
 * broker assigns the authoritative offset and returns it in the
 * ProduceResponse. `timestamp = 0n` lets the broker stamp its own.
 */
export interface WireRecord {
  readonly offset: bigint;
  readonly timestamp: bigint;
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  readonly headers: readonly WireHeader[];
}

/**
 * One header on a wire-v1 record. Key is UTF-8; value is opaque
 * bytes. Order is preserved on delivery.
 */
export interface WireHeader {
  readonly key: string;
  readonly value: Uint8Array;
}

export function encodeWireRecord(w: Writer, r: WireRecord): void {
  w.writeInt64(r.offset);
  w.writeInt64(r.timestamp);
  w.writeLongBytes(r.key);
  w.writeLongBytes(r.value);
  w.writeUint32(r.headers.length);
  for (const h of r.headers) {
    w.writeLongString(h.key);
    w.writeLongBytes(h.value);
  }
}

export function decodeWireRecord(r: Reader): WireRecord {
  const offset = r.readInt64();
  const timestamp = r.readInt64();
  const key = r.readLongBytes().slice();
  const value = r.readLongBytes().slice();
  const headerCount = r.readUint32();
  const headers: WireHeader[] = [];
  for (let i = 0; i < headerCount; i++) {
    const hKey = r.readLongString();
    const hValue = r.readLongBytes().slice();
    headers.push({ key: hKey, value: hValue });
  }
  return { offset, timestamp, key, value, headers };
}

// ----------------------------------------------------------------------------
// ProduceRequest / ProduceResponse
// ----------------------------------------------------------------------------

/**
 * Append one record to a topic partition.
 * Body layout: topic(u32-string), partition(u32), then one inline
 * record (see encodeWireRecord). No reserved framing on the body
 * itself — the Frame layer owns envelope bytes.
 */
export interface ProduceRequest {
  readonly topic: string;
  readonly partition: number;
  readonly record: WireRecord;
}

export function encodeProduceRequest(req: ProduceRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  encodeWireRecord(w, req.record);
  return w.toBytes();
}

export function decodeProduceRequest(body: Uint8Array): ProduceRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  const record = decodeWireRecord(r);
  return { topic, partition, record };
}

/**
 * The broker's acknowledgement of a ProduceRequest. Offset is the
 * authoritative position the record landed at within its partition.
 */
export interface ProduceResponse {
  readonly offset: bigint;
}

export function encodeProduceResponse(resp: ProduceResponse): Uint8Array {
  const w = new Writer();
  w.writeInt64(resp.offset);
  return w.toBytes();
}

export function decodeProduceResponse(body: Uint8Array): ProduceResponse {
  const r = new Reader(body);
  const offset = r.readInt64();
  return { offset };
}

// ----------------------------------------------------------------------------
// FetchRequest
// ----------------------------------------------------------------------------

/**
 * Compression codecs the client is willing to accept on a FetchResponse.
 * Values match the Go `proto.Codec` byte constants. `None` means
 * "send me raw records"; the broker is free to pick whichever
 * compression it prefers within the set the client advertises.
 *
 * Only `None` ships in the TS SDK today; `LZ4` lands when the SDK
 * grows a decoder. The byte value is reserved so an upgraded
 * client stays wire-compatible with the broker's advertisement.
 */
export const Codec = {
  None: 0x00,
  LZ4: 0x01,
} as const;
export type Codec = (typeof Codec)[keyof typeof Codec];

/**
 * A bounded synchronous read from one topic partition.
 *
 * Body layout:
 *   topic(u32-string) | partition(u32) | fromOffset(i64)
 *   | maxRecords(u32) | maxWaitMs(u32) | acceptCodec(u8)
 *
 * `maxWaitMs` is a long-poll hint: the broker may hold the fetch
 * for up to this many milliseconds if `fromOffset` is at the
 * current high-water mark, giving the subscriber a chance to see
 * new records without re-dialing.
 */
export interface FetchRequest {
  readonly topic: string;
  readonly partition: number;
  readonly fromOffset: bigint;
  readonly maxRecords: number;
  readonly maxWaitMs: number;
  readonly acceptCodec: Codec;
}

export function encodeFetchRequest(req: FetchRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  w.writeInt64(req.fromOffset);
  w.writeUint32(req.maxRecords);
  w.writeUint32(req.maxWaitMs);
  w.writeUint8(req.acceptCodec);
  return w.toBytes();
}

export function decodeFetchRequest(body: Uint8Array): FetchRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  const fromOffset = r.readInt64();
  const maxRecords = r.readUint32();
  const maxWaitMs = r.readUint32();
  const acceptCodec = r.readUint8() as Codec;
  return { topic, partition, fromOffset, maxRecords, maxWaitMs, acceptCodec };
}

// ----------------------------------------------------------------------------
// MetadataRequest / MetadataResponse
// ----------------------------------------------------------------------------

/**
 * Ask the broker for topic metadata. Today the response carries
 * only the partition count; broker-level additions (compaction
 * flags, segment sizes) append fields at the end of the response
 * per wire v1's forward-compat rule.
 */
export interface MetadataRequest {
  readonly topic: string;
}

export function encodeMetadataRequest(req: MetadataRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  return w.toBytes();
}

export function decodeMetadataRequest(body: Uint8Array): MetadataRequest {
  const r = new Reader(body);
  return { topic: r.readLongString() };
}

/** Partition count for the queried topic. */
export interface MetadataResponse {
  readonly partitionCount: number;
}

export function encodeMetadataResponse(resp: MetadataResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.partitionCount);
  return w.toBytes();
}

export function decodeMetadataResponse(body: Uint8Array): MetadataResponse {
  const r = new Reader(body);
  return { partitionCount: r.readUint32() };
}

// ----------------------------------------------------------------------------
// HighWaterRequest / HighWaterResponse
// ----------------------------------------------------------------------------

/**
 * The highest offset currently durable in a partition. Consumers
 * compare their position against this to compute lag.
 */
export interface HighWaterRequest {
  readonly topic: string;
  readonly partition: number;
}

export function encodeHighWaterRequest(req: HighWaterRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  return w.toBytes();
}

export function decodeHighWaterRequest(body: Uint8Array): HighWaterRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  return { topic, partition };
}

export interface HighWaterResponse {
  readonly highWater: bigint;
}

export function encodeHighWaterResponse(resp: HighWaterResponse): Uint8Array {
  const w = new Writer();
  w.writeInt64(resp.highWater);
  return w.toBytes();
}

export function decodeHighWaterResponse(body: Uint8Array): HighWaterResponse {
  const r = new Reader(body);
  return { highWater: r.readInt64() };
}

// ----------------------------------------------------------------------------
// CreateTopicRequest
// ----------------------------------------------------------------------------

/**
 * Register a new topic with the broker.
 *
 * Body layout:
 *   name(u32-string) | partitionCount(u32) | retentionMs(i64)
 *   | segmentBytes(i64) | compacted(u8)
 *
 * `retentionMs = 0n` means use the broker's default retention;
 * `segmentBytes = 0n` means use the broker's default segment size.
 * `compacted = true` enables log compaction (per-key last-value
 * semantics) — the mode used by the KV store.
 *
 * The response is a bare Status byte via the frame layer, so no
 * dedicated CreateTopicResponse decoder is needed; use
 * `readStatus` on the response body.
 */
export interface CreateTopicRequest {
  readonly name: string;
  readonly partitionCount: number;
  readonly retentionMs: bigint;
  readonly segmentBytes: bigint;
  readonly compacted: boolean;
}

export function encodeCreateTopicRequest(req: CreateTopicRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.name);
  w.writeUint32(req.partitionCount);
  w.writeInt64(req.retentionMs);
  w.writeInt64(req.segmentBytes);
  w.writeUint8(req.compacted ? 1 : 0);
  return w.toBytes();
}

export function decodeCreateTopicRequest(body: Uint8Array): CreateTopicRequest {
  const r = new Reader(body);
  const name = r.readLongString();
  const partitionCount = r.readUint32();
  const retentionMs = r.readInt64();
  const segmentBytes = r.readInt64();
  const compacted = r.readUint8() !== 0;
  return { name, partitionCount, retentionMs, segmentBytes, compacted };
}

// ----------------------------------------------------------------------------
// CommitRequest
// ----------------------------------------------------------------------------

/**
 * Persist a consumer-group offset.
 *
 * Body layout:
 *   group(u32-string) | topic(u32-string) | partition(u32) | offset(i64)
 *
 * The response is a bare Status byte via the frame layer; use
 * `readStatus` on the response body. On OK, the broker has
 * durably stored `(group, topic, partition) → offset` so a
 * subsequent process restart can resume reading from that offset.
 */
export interface CommitRequest {
  readonly group: string;
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
}

export function encodeCommitRequest(req: CommitRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  w.writeInt64(req.offset);
  return w.toBytes();
}

export function decodeCommitRequest(body: Uint8Array): CommitRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  const topic = r.readLongString();
  const partition = r.readUint32();
  const offset = r.readInt64();
  return { group, topic, partition, offset };
}

// ----------------------------------------------------------------------------
// Consumer groups: JoinGroup / Heartbeat / LeaveGroup
// ----------------------------------------------------------------------------

/**
 * One partition the broker has assigned to this member. `committedOffset`
 * is the group's last durably-committed position for this partition;
 * `-1n` is the NoOffset sentinel meaning "never committed" — the
 * consumer should start reading from offset 0 (or wherever its policy
 * dictates for fresh partitions).
 */
export interface AssignmentEntry {
  readonly topic: string;
  readonly partition: number;
  readonly committedOffset: bigint;
}

/** NoOffset sentinel returned in `AssignmentEntry.committedOffset`. */
export const NoOffset: bigint = -1n;

/**
 * Join (or rejoin) a consumer group. An empty `memberID` asks the
 * broker to assign one; a non-empty `memberID` rejoins an existing
 * member identity (e.g. after a rebalance signal).
 *
 * Body layout:
 *   group(u32-string) | memberID(u32-string)
 *   | topicCount(u32) | repeated topic(u32-string)
 */
export interface JoinGroupRequest {
  readonly group: string;
  readonly memberID: string;
  readonly topics: readonly string[];
}

export function encodeJoinGroupRequest(req: JoinGroupRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  w.writeLongString(req.memberID);
  w.writeUint32(req.topics.length);
  for (const t of req.topics) {
    w.writeLongString(t);
  }
  return w.toBytes();
}

export function decodeJoinGroupRequest(body: Uint8Array): JoinGroupRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  const memberID = r.readLongString();
  const topicCount = r.readUint32();
  const topics: string[] = [];
  for (let i = 0; i < topicCount; i++) {
    topics.push(r.readLongString());
  }
  return { group, memberID, topics };
}

/**
 * Broker's response to a `JoinGroupRequest`. `memberID` is the
 * broker-assigned identity (stable across rebalances for a given
 * member); `generation` ticks every time the group membership
 * changes and must be echoed on every subsequent `heartbeat` /
 * `leaveGroup` call.
 *
 * Body layout:
 *   memberID(u32-string) | generation(u32)
 *   | assignmentCount(u32)
 *   | repeated [topic(u32-string), partition(u32), committedOffset(i64)]
 */
export interface JoinGroupResponse {
  readonly memberID: string;
  readonly generation: number;
  readonly assignments: readonly AssignmentEntry[];
}

export function encodeJoinGroupResponse(resp: JoinGroupResponse): Uint8Array {
  const w = new Writer();
  w.writeLongString(resp.memberID);
  w.writeUint32(resp.generation);
  w.writeUint32(resp.assignments.length);
  for (const a of resp.assignments) {
    w.writeLongString(a.topic);
    w.writeUint32(a.partition);
    w.writeInt64(a.committedOffset);
  }
  return w.toBytes();
}

export function decodeJoinGroupResponse(body: Uint8Array): JoinGroupResponse {
  const r = new Reader(body);
  const memberID = r.readLongString();
  const generation = r.readUint32();
  const assignmentCount = r.readUint32();
  const assignments: AssignmentEntry[] = [];
  for (let i = 0; i < assignmentCount; i++) {
    const topic = r.readLongString();
    const partition = r.readUint32();
    const committedOffset = r.readInt64();
    assignments.push({ topic, partition, committedOffset });
  }
  return { memberID, generation, assignments };
}

/**
 * Report liveness and detect rebalances. `maxWaitMs > 0` turns the
 * call into a long-poll: the broker holds the response until a
 * rebalance is needed or the deadline elapses. `maxWaitMs === 0`
 * preserves fire-and-forget semantics (immediate response).
 *
 * Body layout:
 *   group(u32-string) | memberID(u32-string)
 *   | generation(u32) | maxWaitMs(u32)
 */
export interface HeartbeatRequest {
  readonly group: string;
  readonly memberID: string;
  readonly generation: number;
  readonly maxWaitMs: number;
}

export function encodeHeartbeatRequest(req: HeartbeatRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  w.writeLongString(req.memberID);
  w.writeUint32(req.generation);
  w.writeUint32(req.maxWaitMs);
  return w.toBytes();
}

export function decodeHeartbeatRequest(body: Uint8Array): HeartbeatRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  const memberID = r.readLongString();
  const generation = r.readUint32();
  const maxWaitMs = r.readUint32();
  return { group, memberID, generation, maxWaitMs };
}

/**
 * Broker's response to a heartbeat. `rebalanceNeeded === true`
 * tells the member to rejoin; the member's generation is stale
 * and any records it would fetch at the current generation would
 * be rejected by the broker.
 */
export interface HeartbeatResponse {
  readonly rebalanceNeeded: boolean;
}

export function encodeHeartbeatResponse(resp: HeartbeatResponse): Uint8Array {
  return new Uint8Array([resp.rebalanceNeeded ? 1 : 0]);
}

export function decodeHeartbeatResponse(body: Uint8Array): HeartbeatResponse {
  const r = new Reader(body);
  return { rebalanceNeeded: r.readUint8() !== 0 };
}

/**
 * Deregister a member from a group. Response is a bare Status
 * byte via the frame layer. Calling `leaveGroup` from a clean
 * shutdown path avoids forcing the group to wait for the
 * session-expiry deadline before reassigning this member's
 * partitions.
 *
 * Body layout:
 *   group(u32-string) | memberID(u32-string)
 */
export interface LeaveGroupRequest {
  readonly group: string;
  readonly memberID: string;
}

export function encodeLeaveGroupRequest(req: LeaveGroupRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  w.writeLongString(req.memberID);
  return w.toBytes();
}

export function decodeLeaveGroupRequest(body: Uint8Array): LeaveGroupRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  const memberID = r.readLongString();
  return { group, memberID };
}

// ----------------------------------------------------------------------------
// ListGroupOffsetsRequest / ListGroupOffsetsResponse
// ----------------------------------------------------------------------------

/**
 * One (topic, partition) cursor from `ListGroupOffsets`. Lag is
 * `highWater - committed`; `committed === NoOffset` (-1n) means
 * the partition has been assigned but never committed — typical
 * for a fresh group that hasn't read anything yet.
 */
export interface GroupOffsetEntry {
  readonly topic: string;
  readonly partition: number;
  readonly committed: bigint;
  readonly highWater: bigint;
}

/** Enumerate a group's committed cursors across every touched partition. */
export interface ListGroupOffsetsRequest {
  readonly group: string;
}

export function encodeListGroupOffsetsRequest(req: ListGroupOffsetsRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  return w.toBytes();
}

export function decodeListGroupOffsetsRequest(body: Uint8Array): ListGroupOffsetsRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  return { group };
}

/**
 * One entry per (topic, partition) the group has touched. Order
 * is deterministic (broker sorts by topic, then partition) so
 * CLI output is stable.
 *
 * Body layout:
 *   count(u32) | per entry:
 *     topic(u32-string) | partition(u32) | committed(i64) | highWater(i64)
 */
export interface ListGroupOffsetsResponse {
  readonly entries: readonly GroupOffsetEntry[];
}

export function encodeListGroupOffsetsResponse(resp: ListGroupOffsetsResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.entries.length);
  for (const e of resp.entries) {
    w.writeLongString(e.topic);
    w.writeUint32(e.partition);
    w.writeInt64(e.committed);
    w.writeInt64(e.highWater);
  }
  return w.toBytes();
}

export function decodeListGroupOffsetsResponse(body: Uint8Array): ListGroupOffsetsResponse {
  const r = new Reader(body);
  const count = r.readUint32();
  const entries: GroupOffsetEntry[] = [];
  for (let i = 0; i < count; i++) {
    const topic = r.readLongString();
    const partition = r.readUint32();
    const committed = r.readInt64();
    const highWater = r.readInt64();
    entries.push({ topic, partition, committed, highWater });
  }
  return { entries };
}

// ----------------------------------------------------------------------------
// DeleteGroupRequest
// ----------------------------------------------------------------------------

/**
 * Drop a consumer group from the broker's registry. Irreversible
 * — the group's committed offsets, member registry, and
 * assignments are discarded. Response is a bare Status byte.
 *
 * Body layout: `group(u32-string)`
 */
export interface DeleteGroupRequest {
  readonly group: string;
}

export function encodeDeleteGroupRequest(req: DeleteGroupRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  return w.toBytes();
}

export function decodeDeleteGroupRequest(body: Uint8Array): DeleteGroupRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  return { group };
}

// ----------------------------------------------------------------------------
// FetchSegmentChunkRequest / FetchSegmentChunkResponse
// ----------------------------------------------------------------------------

/**
 * Which file of a segment is being addressed in
 * `FetchSegmentChunk`: the `.log` (record bytes) or the `.idx`
 * (sparse index). Mapped to a single byte over the wire.
 */
export const SegmentKind = {
  Log: 0,
  Idx: 1,
} as const;
export type SegmentKind = (typeof SegmentKind)[keyof typeof SegmentKind];

/**
 * Read a byte range from one segment file. Pair `base` + `kind`
 * to address the file; `(offset, maxBytes)` bounds the read.
 * The broker returns up to `maxBytes`; fewer bytes signal
 * end-of-file at the segment's listed size.
 *
 * Body layout:
 *   topic(u32-string) | partition(u32) | base(i64)
 *   | kind(u8) | offset(i64) | maxBytes(u32)
 */
export interface FetchSegmentChunkRequest {
  readonly topic: string;
  readonly partition: number;
  readonly base: bigint;
  readonly kind: SegmentKind;
  readonly offset: bigint;
  readonly maxBytes: number;
}

export function encodeFetchSegmentChunkRequest(req: FetchSegmentChunkRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  w.writeInt64(req.base);
  w.writeUint8(req.kind);
  w.writeInt64(req.offset);
  w.writeUint32(req.maxBytes);
  return w.toBytes();
}

export function decodeFetchSegmentChunkRequest(body: Uint8Array): FetchSegmentChunkRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  const base = r.readInt64();
  const kind = r.readUint8() as SegmentKind;
  const offset = r.readInt64();
  const maxBytes = r.readUint32();
  return { topic, partition, base, kind, offset, maxBytes };
}

/**
 * The requested byte range. A `bytes.length < maxBytes` response
 * signals end-of-file at the segment's listed size.
 *
 * Body layout: `bytes(u32-length-prefixed opaque bytes)`
 */
export interface FetchSegmentChunkResponse {
  readonly bytes: Uint8Array;
}

export function encodeFetchSegmentChunkResponse(resp: FetchSegmentChunkResponse): Uint8Array {
  const w = new Writer();
  w.writeLongBytes(resp.bytes);
  return w.toBytes();
}

export function decodeFetchSegmentChunkResponse(body: Uint8Array): FetchSegmentChunkResponse {
  const r = new Reader(body);
  // Copy into a fresh buffer so callers don't hold a view into the
  // response's wire frame.
  const view = r.readLongBytes();
  const bytes = new Uint8Array(view.length);
  bytes.set(view);
  return { bytes };
}

// ----------------------------------------------------------------------------
// ListSegmentsRequest / ListSegmentsResponse
// ----------------------------------------------------------------------------

/**
 * One segment's manifest entry: its base offset and the current
 * sizes of the on-disk `.log` and `.idx` files. The broker captures
 * these sizes under the partition mutex when assembling the response
 * so a backup / mirror tool can read a self-consistent prefix of
 * every segment — including the currently-active one — bounded by
 * the listed sizes.
 */
export interface SegmentInfo {
  readonly base: bigint;
  readonly logSize: bigint;
  readonly idxSize: bigint;
}

/** Enumerate the on-disk segment manifest for a `(topic, partition)`. */
export interface ListSegmentsRequest {
  readonly topic: string;
  readonly partition: number;
}

export function encodeListSegmentsRequest(req: ListSegmentsRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  return w.toBytes();
}

export function decodeListSegmentsRequest(body: Uint8Array): ListSegmentsRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  return { topic, partition };
}

/**
 * Segment manifest. Segments appear in ascending base-offset order;
 * the highest-base segment is the broker's currently active one.
 *
 * Body layout:
 *   count(u32) | per segment:
 *     base(i64) | logSize(i64) | idxSize(i64)
 */
export interface ListSegmentsResponse {
  readonly segments: readonly SegmentInfo[];
}

export function encodeListSegmentsResponse(resp: ListSegmentsResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.segments.length);
  for (const s of resp.segments) {
    w.writeInt64(s.base);
    w.writeInt64(s.logSize);
    w.writeInt64(s.idxSize);
  }
  return w.toBytes();
}

export function decodeListSegmentsResponse(body: Uint8Array): ListSegmentsResponse {
  const r = new Reader(body);
  const count = r.readUint32();
  const segments: SegmentInfo[] = [];
  for (let i = 0; i < count; i++) {
    const base = r.readInt64();
    const logSize = r.readInt64();
    const idxSize = r.readInt64();
    segments.push({ base, logSize, idxSize });
  }
  return { segments };
}

// ----------------------------------------------------------------------------
// AddVoterRequest / RemoveVoterRequest
// ----------------------------------------------------------------------------

/**
 * Leader-only RPC — ask the leader to admit `(id, addr)` as a
 * Raft voter. Followers respond with `StatusNotLeader`, which the
 * SDK maps to `NotLeaderError`; the caller can then redirect to
 * the leader surfaced by `clusterStatus`. Response body is a bare
 * Status byte via the frame layer.
 *
 * Body layout: `id(u32-string) | addr(u32-string)`
 */
export interface AddVoterRequest {
  readonly id: string;
  readonly addr: string;
}

export function encodeAddVoterRequest(req: AddVoterRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.id);
  w.writeLongString(req.addr);
  return w.toBytes();
}

export function decodeAddVoterRequest(body: Uint8Array): AddVoterRequest {
  const r = new Reader(body);
  const id = r.readLongString();
  const addr = r.readLongString();
  return { id, addr };
}

/**
 * Leader-only RPC — ask the leader to evict the named voter from
 * the Raft config. Followers respond `StatusNotLeader`. Response
 * body is a bare Status byte via the frame layer.
 *
 * Body layout: `id(u32-string)`
 */
export interface RemoveVoterRequest {
  readonly id: string;
}

export function encodeRemoveVoterRequest(req: RemoveVoterRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.id);
  return w.toBytes();
}

export function decodeRemoveVoterRequest(body: Uint8Array): RemoveVoterRequest {
  const r = new Reader(body);
  const id = r.readLongString();
  return { id };
}

// ----------------------------------------------------------------------------
// ClusterMembersRequest / ClusterMembersResponse
// ----------------------------------------------------------------------------

/** One voter in the Raft configuration — id plus its RPC address. */
export interface ClusterMember {
  readonly id: string;
  readonly addr: string;
}

/**
 * Ask any broker for the current Raft voter roster. Request body
 * is empty; the call is routed locally so any node can serve it.
 * Pair with `ClusterStatus` to see both the roster and who the
 * respondent thinks the leader is.
 */
export interface ClusterMembersRequest {
  readonly _marker?: never;
}

export function encodeClusterMembersRequest(_req: ClusterMembersRequest = {}): Uint8Array {
  return new Uint8Array(0);
}

export function decodeClusterMembersRequest(_body: Uint8Array): ClusterMembersRequest {
  return {};
}

/**
 * The voter roster.
 *
 * Body layout:
 *   count(u32) | per voter: id(u32-string) | addr(u32-string)
 */
export interface ClusterMembersResponse {
  readonly members: readonly ClusterMember[];
}

export function encodeClusterMembersResponse(resp: ClusterMembersResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.members.length);
  for (const m of resp.members) {
    w.writeLongString(m.id);
    w.writeLongString(m.addr);
  }
  return w.toBytes();
}

export function decodeClusterMembersResponse(body: Uint8Array): ClusterMembersResponse {
  const r = new Reader(body);
  const count = r.readUint32();
  const members: ClusterMember[] = [];
  for (let i = 0; i < count; i++) {
    const id = r.readLongString();
    const addr = r.readLongString();
    members.push({ id, addr });
  }
  return { members };
}

// ----------------------------------------------------------------------------
// ClusterStatusRequest / ClusterStatusResponse
// ----------------------------------------------------------------------------

/**
 * Ask the broker to report its Raft leader view. Request body is
 * empty. Each broker answers from its own perspective — hitting
 * different brokers can produce different views during elections.
 */
export interface ClusterStatusRequest {
  readonly _marker?: never;
}

export function encodeClusterStatusRequest(_req: ClusterStatusRequest = {}): Uint8Array {
  return new Uint8Array(0);
}

export function decodeClusterStatusRequest(_body: Uint8Array): ClusterStatusRequest {
  return {};
}

/**
 * The responding broker's Raft view. `nodeID` is this broker's id;
 * `isLeader` reports whether it currently holds leadership;
 * `leaderID` / `leaderAddr` name the leader it last observed —
 * both may be empty during an election or when this broker is not
 * part of a cluster.
 *
 * Body layout:
 *   nodeID(u32-string) | isLeader(u8) | leaderID(u32-string)
 *   | leaderAddr(u32-string)
 */
export interface ClusterStatusResponse {
  readonly nodeID: string;
  readonly isLeader: boolean;
  readonly leaderID: string;
  readonly leaderAddr: string;
}

export function encodeClusterStatusResponse(resp: ClusterStatusResponse): Uint8Array {
  const w = new Writer();
  w.writeLongString(resp.nodeID);
  w.writeUint8(resp.isLeader ? 1 : 0);
  w.writeLongString(resp.leaderID);
  w.writeLongString(resp.leaderAddr);
  return w.toBytes();
}

export function decodeClusterStatusResponse(body: Uint8Array): ClusterStatusResponse {
  const r = new Reader(body);
  const nodeID = r.readLongString();
  const isLeader = r.readUint8() !== 0;
  const leaderID = r.readLongString();
  const leaderAddr = r.readLongString();
  return { nodeID, isLeader, leaderID, leaderAddr };
}

// ----------------------------------------------------------------------------
// DescribeGroupRequest / DescribeGroupResponse
// ----------------------------------------------------------------------------

/**
 * One member's partition list in a `DescribeGroupResponse`. The
 * partition tuple reuses the public `PartitionRef { topic,
 * partition }` shape so the field names stay consistent across the
 * SDK (the Go reference calls the int `Index`; TS normalises to
 * `partition`).
 */
export interface MemberAssignment {
  readonly memberID: string;
  readonly partitions: readonly { readonly topic: string; readonly partition: number }[];
}

/** Ask the manager for the full detail of one consumer group. */
export interface DescribeGroupRequest {
  readonly group: string;
}

export function encodeDescribeGroupRequest(req: DescribeGroupRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.group);
  return w.toBytes();
}

export function decodeDescribeGroupRequest(body: Uint8Array): DescribeGroupRequest {
  const r = new Reader(body);
  const group = r.readLongString();
  return { group };
}

/**
 * Per-member detail for one consumer group, including the group's
 * current generation and its subscription.
 *
 * Body layout:
 *   name(u32-string) | generation(u32)
 *   | topicCount(u32) | topic(u32-string) * topicCount
 *   | memberCount(u32) | per member:
 *       memberID(u32-string) | partitionCount(u32)
 *       | per partition: topic(u32-string) | partition(u32)
 */
export interface DescribeGroupResponse {
  readonly name: string;
  readonly generation: number;
  readonly topics: readonly string[];
  readonly members: readonly MemberAssignment[];
}

export function encodeDescribeGroupResponse(resp: DescribeGroupResponse): Uint8Array {
  const w = new Writer();
  w.writeLongString(resp.name);
  w.writeUint32(resp.generation);
  w.writeUint32(resp.topics.length);
  for (const t of resp.topics) {
    w.writeLongString(t);
  }
  w.writeUint32(resp.members.length);
  for (const m of resp.members) {
    w.writeLongString(m.memberID);
    w.writeUint32(m.partitions.length);
    for (const p of m.partitions) {
      w.writeLongString(p.topic);
      w.writeUint32(p.partition);
    }
  }
  return w.toBytes();
}

export function decodeDescribeGroupResponse(body: Uint8Array): DescribeGroupResponse {
  const r = new Reader(body);
  const name = r.readLongString();
  const generation = r.readUint32();
  const topicCount = r.readUint32();
  const topics: string[] = [];
  for (let i = 0; i < topicCount; i++) {
    topics.push(r.readLongString());
  }
  const memberCount = r.readUint32();
  const members: MemberAssignment[] = [];
  for (let i = 0; i < memberCount; i++) {
    const memberID = r.readLongString();
    const partitionCount = r.readUint32();
    const partitions: { topic: string; partition: number }[] = [];
    for (let j = 0; j < partitionCount; j++) {
      const topic = r.readLongString();
      const partition = r.readUint32();
      partitions.push({ topic, partition });
    }
    members.push({ memberID, partitions });
  }
  return { name, generation, topics, members };
}

// ----------------------------------------------------------------------------
// ListGroupsRequest / ListGroupsResponse
// ----------------------------------------------------------------------------

/**
 * One consumer group's summary in a `ListGroupsResponse`. `topics`
 * is the group's current subscription; `memberCount` is the live
 * member count at the broker's generation `generation`.
 */
export interface GroupSummary {
  readonly name: string;
  readonly generation: number;
  readonly memberCount: number;
  readonly topics: readonly string[];
}

/**
 * List every consumer group the manager knows about. Request body
 * is empty — no filters are supported by the broker today.
 */
export interface ListGroupsRequest {
  readonly _marker?: never;
}

export function encodeListGroupsRequest(_req: ListGroupsRequest = {}): Uint8Array {
  return new Uint8Array(0);
}

export function decodeListGroupsRequest(_body: Uint8Array): ListGroupsRequest {
  return {};
}

/**
 * Broker's response to `ListGroups`. Order is unspecified.
 *
 * Body layout:
 *   count(u32) | for each group:
 *     name(u32-string) | generation(u32) | memberCount(u32)
 *     | topicCount(u32) | topic(u32-string) * topicCount
 */
export interface ListGroupsResponse {
  readonly groups: readonly GroupSummary[];
}

export function encodeListGroupsResponse(resp: ListGroupsResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.groups.length);
  for (const g of resp.groups) {
    w.writeLongString(g.name);
    w.writeUint32(g.generation);
    w.writeUint32(g.memberCount);
    w.writeUint32(g.topics.length);
    for (const t of g.topics) {
      w.writeLongString(t);
    }
  }
  return w.toBytes();
}

export function decodeListGroupsResponse(body: Uint8Array): ListGroupsResponse {
  const r = new Reader(body);
  const count = r.readUint32();
  const groups: GroupSummary[] = [];
  for (let i = 0; i < count; i++) {
    const name = r.readLongString();
    const generation = r.readUint32();
    const memberCount = r.readUint32();
    const topicCount = r.readUint32();
    const topics: string[] = [];
    for (let j = 0; j < topicCount; j++) {
      topics.push(r.readLongString());
    }
    groups.push({ name, generation, memberCount, topics });
  }
  return { groups };
}

// ----------------------------------------------------------------------------
// UpdateTopicConfigRequest
// ----------------------------------------------------------------------------

/**
 * Change a topic's retention and segment-size settings without
 * recreating it. `partitionCount` is NOT modifiable here —
 * changing it would break per-partition ordering invariants for
 * already-produced records.
 *
 * Body layout:
 *   name(u32-string) | retentionMs(i64) | segmentBytes(i64)
 *
 * `retentionMs = 0n` means "revert to the broker's default
 * retention"; `segmentBytes = 0n` means "revert to the broker's
 * default segment size". Response is a bare Status byte.
 */
export interface UpdateTopicConfigRequest {
  readonly name: string;
  readonly retentionMs: bigint;
  readonly segmentBytes: bigint;
}

export function encodeUpdateTopicConfigRequest(req: UpdateTopicConfigRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.name);
  w.writeInt64(req.retentionMs);
  w.writeInt64(req.segmentBytes);
  return w.toBytes();
}

export function decodeUpdateTopicConfigRequest(body: Uint8Array): UpdateTopicConfigRequest {
  const r = new Reader(body);
  const name = r.readLongString();
  const retentionMs = r.readInt64();
  const segmentBytes = r.readInt64();
  return { name, retentionMs, segmentBytes };
}

// ----------------------------------------------------------------------------
// DeleteTopicRequest
// ----------------------------------------------------------------------------

/**
 * Remove a topic and every record on it. Irreversible.
 *
 * Body layout:
 *   name(u32-string)
 *
 * The response is a bare Status byte via the frame layer, so no
 * dedicated DeleteTopicResponse decoder is needed; use
 * `readStatus` on the response body. The broker returns
 * `UnknownTopic` when the topic doesn't exist and `Unauthorized`
 * / `Forbidden` on principal-scoped failures.
 */
export interface DeleteTopicRequest {
  readonly name: string;
}

export function encodeDeleteTopicRequest(req: DeleteTopicRequest): Uint8Array {
  const w = new Writer();
  w.writeLongString(req.name);
  return w.toBytes();
}

export function decodeDeleteTopicRequest(body: Uint8Array): DeleteTopicRequest {
  const r = new Reader(body);
  const name = r.readLongString();
  return { name };
}

// ----------------------------------------------------------------------------
// ListTopicsRequest / ListTopicsResponse
// ----------------------------------------------------------------------------

/**
 * One topic's registry entry as the broker returns it from
 * `ListTopics`. `account` is the tenant stamped by the broker at
 * CreateTopic time from the creating Principal's
 * `holocron.account` claim; clients cannot set it directly. An
 * empty string means the topic is unowned — visible only to
 * operator (empty-account) principals. The `Compacted` flag on the
 * Go `TopicConfig` is NOT on this wire by design.
 */
export interface TopicConfig {
  readonly name: string;
  readonly partitionCount: number;
  readonly retentionMs: bigint;
  readonly segmentBytes: bigint;
  readonly account: string;
}

/**
 * List every topic the broker knows about. The request body is
 * empty — no filters are supported by the broker today.
 */
export interface ListTopicsRequest {
  readonly _marker?: never;
}

export function encodeListTopicsRequest(_req: ListTopicsRequest = {}): Uint8Array {
  return new Uint8Array(0);
}

export function decodeListTopicsRequest(_body: Uint8Array): ListTopicsRequest {
  return {};
}

/**
 * Broker's response to `ListTopics`. Order is unspecified — do not
 * assume insertion order or lexicographic order.
 *
 * Body layout:
 *   count(u32) | for each topic:
 *     name(u32-string) | partitionCount(u32) | retentionMs(i64)
 *     | segmentBytes(i64) | account(u32-string)
 */
export interface ListTopicsResponse {
  readonly topics: readonly TopicConfig[];
}

export function encodeListTopicsResponse(resp: ListTopicsResponse): Uint8Array {
  const w = new Writer();
  w.writeUint32(resp.topics.length);
  for (const t of resp.topics) {
    w.writeLongString(t.name);
    w.writeUint32(t.partitionCount);
    w.writeInt64(t.retentionMs);
    w.writeInt64(t.segmentBytes);
    w.writeLongString(t.account);
  }
  return w.toBytes();
}

export function decodeListTopicsResponse(body: Uint8Array): ListTopicsResponse {
  const r = new Reader(body);
  const count = r.readUint32();
  const topics: TopicConfig[] = [];
  for (let i = 0; i < count; i++) {
    const name = r.readLongString();
    const partitionCount = r.readUint32();
    const retentionMs = r.readInt64();
    const segmentBytes = r.readInt64();
    const account = r.readLongString();
    topics.push({ name, partitionCount, retentionMs, segmentBytes, account });
  }
  return { topics };
}

// ----------------------------------------------------------------------------
// Framed records (used inside FetchResponse)
// ----------------------------------------------------------------------------

/**
 * Framed-record envelope — the on-disk + fetch-response format:
 *
 *     u32 body_length | body_bytes | u32 crc32c
 *
 * `body_bytes` is an inline WireRecord. `crc32c` covers only the
 * body, computed via Castagnoli (matches the Go broker's
 * `encodeFramedRecord` byte-for-byte, so SDK-written frames land
 * on the broker's disk unchanged).
 *
 * ProduceBatchRequest uses the simpler inline record encoding
 * (no framing, no CRC) — framing only appears on the response /
 * on-disk side.
 */
export function encodeFramedRecord(w: Writer, r: WireRecord): void {
  const bodyWriter = new Writer();
  encodeWireRecord(bodyWriter, r);
  const body = bodyWriter.toBytes();
  w.writeUint32(body.length);
  w.writeBytes(body);
  w.writeUint32(crc32c(body));
}

export function decodeFramedRecord(r: Reader): WireRecord {
  const bodyLen = r.readUint32();
  const body = r.readBytes(bodyLen);
  const haveCRC = r.readUint32();
  const wantCRC = crc32c(body);
  if (haveCRC !== wantCRC) {
    throw new ProtocolError(
      `framed record CRC mismatch: got 0x${haveCRC.toString(16)}, want 0x${wantCRC.toString(16)}`,
    );
  }
  // Decode the body as an inline WireRecord. Copy the slice so the
  // caller doesn't hold a view into our Reader's buffer.
  return decodeWireRecord(new Reader(body.slice()));
}

// ----------------------------------------------------------------------------
// FetchResponse
// ----------------------------------------------------------------------------

/**
 * Long-poll fetch result. `codec` signals how the records were
 * serialised on the wire — `None` is inline framed records;
 * `LZ4` wraps the same `count(u32) | framed records…` payload in
 * a 4-byte uncompressed-length prefix + LZ4 block. This SDK
 * decodes `None` only today; LZ4 support lands when a decoder
 * dependency is added.
 */
export interface FetchResponse {
  readonly codec: Codec;
  readonly records: readonly WireRecord[];
}

export function encodeFetchResponse(resp: FetchResponse): Uint8Array {
  if (resp.codec !== Codec.None) {
    throw new ProtocolError(
      `FetchResponse encoder only supports codec=None, got 0x${resp.codec.toString(16)}`,
    );
  }
  const w = new Writer();
  w.writeUint8(Codec.None);
  w.writeUint32(resp.records.length);
  for (const rec of resp.records) {
    encodeFramedRecord(w, rec);
  }
  return w.toBytes();
}

export function decodeFetchResponse(body: Uint8Array): FetchResponse {
  const r = new Reader(body);
  const codec = r.readUint8() as Codec;
  let payload: Reader;
  if (codec === Codec.None) {
    payload = r;
  } else if (codec === Codec.LZ4) {
    const uncompressedLen = r.readUint32();
    const compressed = r.readBytes(r.remaining);
    const inflated = decodeLz4Block(compressed, uncompressedLen);
    payload = new Reader(inflated);
  } else {
    throw new ProtocolError(
      `FetchResponse decoder: unknown codec 0x${(codec as number).toString(16)}`,
    );
  }
  const count = payload.readUint32();
  const records: WireRecord[] = [];
  for (let i = 0; i < count; i++) {
    records.push(decodeFramedRecord(payload));
  }
  return { codec, records };
}

// ----------------------------------------------------------------------------
// ProduceBatchRequest / ProduceBatchResponse
// ----------------------------------------------------------------------------

/**
 * Append many records in one round trip. Records are encoded
 * inline (no framing, no CRC); this differs from FetchResponse,
 * where the on-disk framing bubbles up to the client. `codec`
 * is reserved for compressed batches — only `None` is supported
 * on the TS side today.
 */
export interface ProduceBatchRequest {
  readonly topic: string;
  readonly partition: number;
  readonly codec: Codec;
  readonly records: readonly WireRecord[];
}

export function encodeProduceBatchRequest(req: ProduceBatchRequest): Uint8Array {
  if (req.codec !== Codec.None) {
    throw new ProtocolError(
      `ProduceBatchRequest encoder only supports codec=None, got 0x${req.codec.toString(16)}`,
    );
  }
  const w = new Writer();
  w.writeLongString(req.topic);
  w.writeUint32(req.partition);
  w.writeUint8(req.codec);
  w.writeUint32(req.records.length);
  for (const rec of req.records) {
    encodeWireRecord(w, rec);
  }
  return w.toBytes();
}

export function decodeProduceBatchRequest(body: Uint8Array): ProduceBatchRequest {
  const r = new Reader(body);
  const topic = r.readLongString();
  const partition = r.readUint32();
  const codec = r.readUint8() as Codec;
  if (codec !== Codec.None) {
    throw new ProtocolError(
      `ProduceBatchRequest decoder only supports codec=None (got 0x${codec.toString(16)})`,
    );
  }
  const count = r.readUint32();
  const records: WireRecord[] = [];
  for (let i = 0; i < count; i++) {
    records.push(decodeWireRecord(r));
  }
  return { topic, partition, codec, records };
}

/**
 * Broker acknowledgement of a ProduceBatchRequest. The batch lands
 * contiguously at `baseOffset`; each record's authoritative offset
 * is `baseOffset + i` for i in [0, count).
 */
export interface ProduceBatchResponse {
  readonly baseOffset: bigint;
  readonly count: number;
}

export function encodeProduceBatchResponse(resp: ProduceBatchResponse): Uint8Array {
  const w = new Writer();
  w.writeInt64(resp.baseOffset);
  w.writeUint32(resp.count);
  return w.toBytes();
}

export function decodeProduceBatchResponse(body: Uint8Array): ProduceBatchResponse {
  const r = new Reader(body);
  const baseOffset = r.readInt64();
  const count = r.readUint32();
  return { baseOffset, count };
}
