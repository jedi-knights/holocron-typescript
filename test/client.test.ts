/**
 * Client facade tests.
 *
 * A minimal "broker" implemented as an in-process TCP server that
 * decodes the opcode-specific requests we care about and returns
 * well-formed responses. Exercises the Client's happy-path and
 * error-path behaviour end-to-end — encode → send → decode → the
 * caller's typed result.
 */

import * as net from "node:net";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Client } from "../src/client.js";
import { NotLeaderError, TopicExistsError, UnknownTopicError } from "../src/errors.js";
import { HeaderProducerID, HeaderProducerSeq } from "../src/idempotency.js";
import { DefaultPartitioner } from "../src/partitioner.js";
import {
  Codec,
  OpCode,
  SegmentKind,
  Status,
  type WireRecord,
  Writer,
  decodeAddVoterRequest,
  decodeCommitRequest,
  decodeCreateTopicRequest,
  decodeDeleteGroupRequest,
  decodeDeleteTopicRequest,
  decodeDescribeGroupRequest,
  decodeFetchRequest,
  decodeFetchSegmentChunkRequest,
  decodeFrame,
  decodeHandshakeRequest,
  decodeHeartbeatRequest,
  decodeHighWaterRequest,
  decodeJoinGroupRequest,
  decodeLeaveGroupRequest,
  decodeListGroupOffsetsRequest,
  decodeListSegmentsRequest,
  decodeMetadataRequest,
  decodeProduceBatchRequest,
  decodeProduceRequest,
  decodeRemoveVoterRequest,
  decodeUpdateTopicConfigRequest,
  encodeClusterMembersResponse,
  encodeClusterStatusResponse,
  encodeDescribeGroupResponse,
  encodeFetchResponse,
  encodeFetchSegmentChunkResponse,
  encodeFrame,
  encodeHandshakeResponse,
  encodeHeartbeatResponse,
  encodeHighWaterResponse,
  encodeJoinGroupResponse,
  encodeListGroupOffsetsResponse,
  encodeListGroupsResponse,
  encodeListSegmentsResponse,
  encodeListTopicsResponse,
  encodeMetadataResponse,
  encodeProduceBatchResponse,
  encodeProduceResponse,
} from "../src/wire.js";

class MockBroker {
  private server: net.Server;
  private port = 0;
  private readonly connections: net.Socket[] = [];
  private partitionCounts = new Map<string, number>();
  private highWaters = new Map<string, bigint>(); // key: "topic#partition"
  private readonly log = new Map<string, WireRecord[]>(); // key: "topic#partition"
  private nextOffset = new Map<string, bigint>();
  private existingTopics = new Set<string>();
  /** Committed offsets, key: "group#topic#partition". */
  private readonly commits = new Map<string, bigint>();
  /**
   * Monotonically-increasing group generation. Each JoinGroup
   * bumps it so the test can assert on the broker-side value.
   * Keyed by group name.
   */
  private readonly groupGeneration = new Map<string, number>();
  /** Set of leave-group calls, keyed by "group#memberID". */
  private readonly leaveCalls = new Set<string>();
  /** Fetch observations — last-wins per (topic, partition). */
  readonly fetches: Array<{ topic: string; partition: number; acceptCodec: Codec }> = [];
  /** Test-only group registry for ListGroups. Keyed by group name. */
  private readonly groups = new Map<
    string,
    { generation: number; memberCount: number; topics: readonly string[] }
  >();
  /** Test-only full detail for DescribeGroup. Keyed by group name. */
  private readonly groupDetail = new Map<
    string,
    {
      generation: number;
      topics: readonly string[];
      members: readonly {
        memberID: string;
        partitions: readonly { topic: string; partition: number }[];
      }[];
    }
  >();
  /** Test-only committed-offset snapshot for ListGroupOffsets. Keyed by group name. */
  private readonly groupOffsetEntries = new Map<
    string,
    readonly { topic: string; partition: number; committed: bigint; highWater: bigint }[]
  >();
  /** Test-only topic-config observations — last-wins per topic. */
  readonly topicConfigUpdates = new Map<string, { retentionMs: bigint; segmentBytes: bigint }>();
  /** Test-only Raft view returned by ClusterStatus. */
  clusterStatus: {
    nodeID: string;
    isLeader: boolean;
    leaderID: string;
    leaderAddr: string;
  } = { nodeID: "node-mock", isLeader: true, leaderID: "node-mock", leaderAddr: "127.0.0.1:9094" };
  /** Test-only voter roster returned by ClusterMembers. */
  clusterMembers: readonly { id: string; addr: string }[] = [
    { id: "node-mock", addr: "127.0.0.1:9094" },
  ];
  /** Set to force AddVoter / RemoveVoter to respond NotLeader. */
  voterRpcNotLeader = false;
  /** AddVoter observations — appended in call order. */
  readonly addVoterCalls: Array<{ id: string; addr: string }> = [];
  /** RemoveVoter observations — appended in call order. */
  readonly removeVoterCalls: string[] = [];
  /** Test-only segment manifests. Keyed by `topic#partition`. */
  private readonly segmentManifests = new Map<
    string,
    readonly { base: bigint; logSize: bigint; idxSize: bigint }[]
  >();
  /** Test-only segment file contents. Keyed by `topic#partition#base#kind`. */
  private readonly segmentFiles = new Map<string, Uint8Array>();
  /** FetchSegmentChunk observations — appended in call order. */
  readonly fetchSegmentChunkCalls: Array<{
    topic: string;
    partition: number;
    base: bigint;
    kind: SegmentKind;
    offset: bigint;
    maxBytes: number;
  }> = [];
  /**
   * Install a canned HeartbeatResponse — subsequent heartbeats
   * return this value (default: rebalanceNeeded=false).
   */
  nextHeartbeatRebalance = false;
  /**
   * Set to a Status other than OK to force CreateTopic to fail
   * with that status (useful for testing the error-path mapping).
   */
  createTopicFailure: Status | null = null;
  /**
   * Set to a Status to force Metadata to fail with that status.
   */
  metadataFailure: Status | null = null;

  constructor() {
    this.server = net.createServer((sock) => this.onConnection(sock));
  }

  async start(): Promise<number> {
    return new Promise<number>((resolve) => {
      this.server.listen(0, "127.0.0.1", () => {
        const addr = this.server.address();
        if (typeof addr === "string" || addr === null) {
          throw new Error("unexpected address shape");
        }
        this.port = addr.port;
        resolve(addr.port);
      });
    });
  }

  get boundPort(): number {
    return this.port;
  }

  setTopic(name: string, partitionCount: number): void {
    this.partitionCounts.set(name, partitionCount);
    this.existingTopics.add(name);
  }

  /** Test-only: seed a consumer group so `listGroups` surfaces it. */
  setGroup(name: string, generation: number, memberCount: number, topics: readonly string[]): void {
    this.groups.set(name, { generation, memberCount, topics });
  }

  /** Test-only: seed a segment manifest so `listSegments` can return it. */
  setSegments(
    topic: string,
    partition: number,
    segments: readonly { base: bigint; logSize: bigint; idxSize: bigint }[],
  ): void {
    this.segmentManifests.set(`${topic}#${partition}`, segments);
  }

  /** Test-only: seed a segment file so `fetchSegmentChunk` can return byte ranges. */
  setSegmentFile(
    topic: string,
    partition: number,
    base: bigint,
    kind: SegmentKind,
    contents: Uint8Array,
  ): void {
    this.segmentFiles.set(`${topic}#${partition}#${base}#${kind}`, contents);
  }

  /** Test-only: seed committed-offset entries so `listGroupOffsets` can return them. */
  setGroupOffsets(
    name: string,
    entries: readonly { topic: string; partition: number; committed: bigint; highWater: bigint }[],
  ): void {
    this.groupOffsetEntries.set(name, entries);
  }

  /** Test-only: seed full detail for one group so `describeGroup` can return it. */
  setGroupDetail(
    name: string,
    detail: {
      generation: number;
      topics: readonly string[];
      members: readonly {
        memberID: string;
        partitions: readonly { topic: string; partition: number }[];
      }[];
    },
  ): void {
    this.groupDetail.set(name, detail);
  }

  /** Test-helper: snapshot of records the broker has recorded. */
  recordsFor(topic: string, partition: number): readonly WireRecord[] {
    return this.log.get(`${topic}#${partition}`) ?? [];
  }

  /** Test-helper: committed offset for a (group, topic, partition) triple. */
  commitFor(group: string, topic: string, partition: number): bigint | undefined {
    return this.commits.get(`${group}#${topic}#${partition}`);
  }

  /** Test-helper: did `(group, memberID)` call leaveGroup? */
  didLeave(group: string, memberID: string): boolean {
    return this.leaveCalls.has(`${group}#${memberID}`);
  }

  async stop(): Promise<void> {
    for (const s of this.connections) {
      s.destroy();
    }
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  private onConnection(sock: net.Socket): void {
    this.connections.push(sock);
    let buf = new Uint8Array(0);
    sock.on("data", (chunk) => {
      const merged = new Uint8Array(buf.length + chunk.length);
      merged.set(buf, 0);
      merged.set(chunk, buf.length);
      buf = merged;
      for (;;) {
        const parsed = decodeFrame(buf);
        if (parsed === null) {
          return;
        }
        buf = buf.slice(parsed.consumed);
        this.handle(sock, parsed.frame);
      }
    });
    sock.on("error", () => {
      /* swallow */
    });
  }

  private handle(sock: net.Socket, frame: { op: number; body: Uint8Array }): void {
    if (frame.op === OpCode.Handshake) {
      try {
        decodeHandshakeRequest(frame.body);
      } catch {
        sock.destroy();
        return;
      }
      sock.write(
        encodeFrame({
          op: OpCode.Handshake,
          body: encodeHandshakeResponse({ status: Status.OK, message: "" }),
        }),
      );
      return;
    }
    if (frame.op === OpCode.Produce) {
      const req = decodeProduceRequest(frame.body);
      const key = `${req.topic}#${req.partition}`;
      const offset = this.nextOffset.get(key) ?? 0n;
      this.nextOffset.set(key, offset + 1n);
      this.highWaters.set(key, offset + 1n);
      const stamped: WireRecord = { ...req.record, offset };
      const partitionLog = this.log.get(key) ?? [];
      partitionLog.push(stamped);
      this.log.set(key, partitionLog);
      const body = new Uint8Array([Status.OK, ...encodeProduceResponse({ offset })]);
      sock.write(encodeFrame({ op: OpCode.Produce, body }));
      return;
    }
    if (frame.op === OpCode.ProduceBatch) {
      const req = decodeProduceBatchRequest(frame.body);
      const key = `${req.topic}#${req.partition}`;
      const baseOffset = this.nextOffset.get(key) ?? 0n;
      const partitionLog = this.log.get(key) ?? [];
      for (let i = 0; i < req.records.length; i++) {
        const rec = req.records[i];
        if (rec === undefined) {
          continue;
        }
        partitionLog.push({ ...rec, offset: baseOffset + BigInt(i) });
      }
      this.log.set(key, partitionLog);
      const after = baseOffset + BigInt(req.records.length);
      this.nextOffset.set(key, after);
      this.highWaters.set(key, after);
      const body = new Uint8Array([
        Status.OK,
        ...encodeProduceBatchResponse({ baseOffset, count: req.records.length }),
      ]);
      sock.write(encodeFrame({ op: OpCode.ProduceBatch, body }));
      return;
    }
    if (frame.op === OpCode.Fetch) {
      const req = decodeFetchRequest(frame.body);
      this.fetches.push({
        topic: req.topic,
        partition: req.partition,
        acceptCodec: req.acceptCodec,
      });
      const key = `${req.topic}#${req.partition}`;
      const partitionLog = this.log.get(key) ?? [];
      const start = Number(req.fromOffset);
      const slice = partitionLog.slice(start, start + req.maxRecords);
      const body = new Uint8Array([
        Status.OK,
        ...encodeFetchResponse({ codec: Codec.None, records: slice }),
      ]);
      sock.write(encodeFrame({ op: OpCode.Fetch, body }));
      return;
    }
    if (frame.op === OpCode.Metadata) {
      const req = decodeMetadataRequest(frame.body);
      if (this.metadataFailure !== null) {
        sock.write(
          encodeFrame({ op: OpCode.Metadata, body: errBody(this.metadataFailure, "nope") }),
        );
        return;
      }
      const pc = this.partitionCounts.get(req.topic);
      if (pc === undefined) {
        sock.write(
          encodeFrame({
            op: OpCode.Metadata,
            body: errBody(Status.UnknownTopic, `topic ${req.topic}`),
          }),
        );
        return;
      }
      const body = new Uint8Array([Status.OK, ...encodeMetadataResponse({ partitionCount: pc })]);
      sock.write(encodeFrame({ op: OpCode.Metadata, body }));
      return;
    }
    if (frame.op === OpCode.HighWater) {
      const req = decodeHighWaterRequest(frame.body);
      const key = `${req.topic}#${req.partition}`;
      const hw = this.highWaters.get(key) ?? 0n;
      const body = new Uint8Array([Status.OK, ...encodeHighWaterResponse({ highWater: hw })]);
      sock.write(encodeFrame({ op: OpCode.HighWater, body }));
      return;
    }
    if (frame.op === OpCode.Commit) {
      const req = decodeCommitRequest(frame.body);
      this.commits.set(`${req.group}#${req.topic}#${req.partition}`, req.offset);
      sock.write(encodeFrame({ op: OpCode.Commit, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.JoinGroup) {
      const req = decodeJoinGroupRequest(frame.body);
      const generation = (this.groupGeneration.get(req.group) ?? 0) + 1;
      this.groupGeneration.set(req.group, generation);
      const memberID = req.memberID === "" ? `m-${generation}` : req.memberID;
      // Fabricate an assignment: every requested topic, partitions
      // 0..partitionCount-1 (from setTopic), committedOffset read
      // from the commit map (or -1 if never committed).
      const assignments = [];
      for (const topic of req.topics) {
        const pc = this.partitionCounts.get(topic) ?? 1;
        for (let p = 0; p < pc; p++) {
          const committed = this.commits.get(`${req.group}#${topic}#${p}`) ?? -1n;
          assignments.push({ topic, partition: p, committedOffset: committed });
        }
      }
      const body = new Uint8Array([
        Status.OK,
        ...encodeJoinGroupResponse({ memberID, generation, assignments }),
      ]);
      sock.write(encodeFrame({ op: OpCode.JoinGroup, body }));
      return;
    }
    if (frame.op === OpCode.Heartbeat) {
      decodeHeartbeatRequest(frame.body); // validates format
      const body = new Uint8Array([
        Status.OK,
        ...encodeHeartbeatResponse({ rebalanceNeeded: this.nextHeartbeatRebalance }),
      ]);
      sock.write(encodeFrame({ op: OpCode.Heartbeat, body }));
      return;
    }
    if (frame.op === OpCode.LeaveGroup) {
      const req = decodeLeaveGroupRequest(frame.body);
      this.leaveCalls.add(`${req.group}#${req.memberID}`);
      sock.write(encodeFrame({ op: OpCode.LeaveGroup, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.CreateTopic) {
      const req = decodeCreateTopicRequest(frame.body);
      if (this.createTopicFailure !== null) {
        sock.write(
          encodeFrame({ op: OpCode.CreateTopic, body: errBody(this.createTopicFailure, req.name) }),
        );
        return;
      }
      if (this.existingTopics.has(req.name)) {
        sock.write(
          encodeFrame({ op: OpCode.CreateTopic, body: errBody(Status.TopicExists, req.name) }),
        );
        return;
      }
      this.existingTopics.add(req.name);
      this.partitionCounts.set(req.name, req.partitionCount);
      sock.write(encodeFrame({ op: OpCode.CreateTopic, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.ClusterStatus) {
      const body = new Uint8Array([Status.OK, ...encodeClusterStatusResponse(this.clusterStatus)]);
      sock.write(encodeFrame({ op: OpCode.ClusterStatus, body }));
      return;
    }
    if (frame.op === OpCode.FetchSegmentChunk) {
      const req = decodeFetchSegmentChunkRequest(frame.body);
      this.fetchSegmentChunkCalls.push({
        topic: req.topic,
        partition: req.partition,
        base: req.base,
        kind: req.kind,
        offset: req.offset,
        maxBytes: req.maxBytes,
      });
      const file =
        this.segmentFiles.get(`${req.topic}#${req.partition}#${req.base}#${req.kind}`) ??
        new Uint8Array(0);
      const start = Number(req.offset);
      const end = Math.min(file.length, start + req.maxBytes);
      const slice = start >= file.length ? new Uint8Array(0) : file.subarray(start, end);
      // Copy so the response owns its bytes (encoder reads them synchronously).
      const chunk = new Uint8Array(slice.length);
      chunk.set(slice);
      const body = new Uint8Array([
        Status.OK,
        ...encodeFetchSegmentChunkResponse({ bytes: chunk }),
      ]);
      sock.write(encodeFrame({ op: OpCode.FetchSegmentChunk, body }));
      return;
    }
    if (frame.op === OpCode.ListSegments) {
      const req = decodeListSegmentsRequest(frame.body);
      const segments = this.segmentManifests.get(`${req.topic}#${req.partition}`) ?? [];
      const body = new Uint8Array([Status.OK, ...encodeListSegmentsResponse({ segments })]);
      sock.write(encodeFrame({ op: OpCode.ListSegments, body }));
      return;
    }
    if (frame.op === OpCode.ClusterMembers) {
      const body = new Uint8Array([
        Status.OK,
        ...encodeClusterMembersResponse({ members: this.clusterMembers }),
      ]);
      sock.write(encodeFrame({ op: OpCode.ClusterMembers, body }));
      return;
    }
    if (frame.op === OpCode.AddVoter) {
      const req = decodeAddVoterRequest(frame.body);
      if (this.voterRpcNotLeader) {
        sock.write(encodeFrame({ op: OpCode.AddVoter, body: errBody(Status.NotLeader, req.id) }));
        return;
      }
      this.addVoterCalls.push({ id: req.id, addr: req.addr });
      sock.write(encodeFrame({ op: OpCode.AddVoter, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.RemoveVoter) {
      const req = decodeRemoveVoterRequest(frame.body);
      if (this.voterRpcNotLeader) {
        sock.write(
          encodeFrame({ op: OpCode.RemoveVoter, body: errBody(Status.NotLeader, req.id) }),
        );
        return;
      }
      this.removeVoterCalls.push(req.id);
      sock.write(encodeFrame({ op: OpCode.RemoveVoter, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.UpdateTopicConfig) {
      const req = decodeUpdateTopicConfigRequest(frame.body);
      if (!this.existingTopics.has(req.name)) {
        sock.write(
          encodeFrame({
            op: OpCode.UpdateTopicConfig,
            body: errBody(Status.UnknownTopic, req.name),
          }),
        );
        return;
      }
      this.topicConfigUpdates.set(req.name, {
        retentionMs: req.retentionMs,
        segmentBytes: req.segmentBytes,
      });
      sock.write(encodeFrame({ op: OpCode.UpdateTopicConfig, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.DeleteTopic) {
      const req = decodeDeleteTopicRequest(frame.body);
      if (!this.existingTopics.has(req.name)) {
        sock.write(
          encodeFrame({ op: OpCode.DeleteTopic, body: errBody(Status.UnknownTopic, req.name) }),
        );
        return;
      }
      this.existingTopics.delete(req.name);
      this.partitionCounts.delete(req.name);
      sock.write(encodeFrame({ op: OpCode.DeleteTopic, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.ListGroupOffsets) {
      const req = decodeListGroupOffsetsRequest(frame.body);
      const entries = [...(this.groupOffsetEntries.get(req.group) ?? [])];
      const body = new Uint8Array([Status.OK, ...encodeListGroupOffsetsResponse({ entries })]);
      sock.write(encodeFrame({ op: OpCode.ListGroupOffsets, body }));
      return;
    }
    if (frame.op === OpCode.DeleteGroup) {
      const req = decodeDeleteGroupRequest(frame.body);
      if (!this.groups.has(req.group) && !this.groupDetail.has(req.group)) {
        sock.write(
          encodeFrame({
            op: OpCode.DeleteGroup,
            body: errBody(Status.UnknownMember, req.group),
          }),
        );
        return;
      }
      this.groups.delete(req.group);
      this.groupDetail.delete(req.group);
      sock.write(encodeFrame({ op: OpCode.DeleteGroup, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.DescribeGroup) {
      const req = decodeDescribeGroupRequest(frame.body);
      const detail = this.groupDetail.get(req.group);
      if (detail === undefined) {
        sock.write(
          encodeFrame({
            op: OpCode.DescribeGroup,
            body: errBody(Status.UnknownMember, req.group),
          }),
        );
        return;
      }
      const body = new Uint8Array([
        Status.OK,
        ...encodeDescribeGroupResponse({ name: req.group, ...detail }),
      ]);
      sock.write(encodeFrame({ op: OpCode.DescribeGroup, body }));
      return;
    }
    if (frame.op === OpCode.ListGroups) {
      const groups = [...this.groups.entries()].map(([name, g]) => ({
        name,
        generation: g.generation,
        memberCount: g.memberCount,
        topics: g.topics,
      }));
      const body = new Uint8Array([Status.OK, ...encodeListGroupsResponse({ groups })]);
      sock.write(encodeFrame({ op: OpCode.ListGroups, body }));
      return;
    }
    if (frame.op === OpCode.ListTopics) {
      const topics = [...this.existingTopics].map((name) => ({
        name,
        partitionCount: this.partitionCounts.get(name) ?? 0,
        retentionMs: 0n,
        segmentBytes: 0n,
        account: "",
      }));
      const body = new Uint8Array([Status.OK, ...encodeListTopicsResponse({ topics })]);
      sock.write(encodeFrame({ op: OpCode.ListTopics, body }));
      return;
    }
    sock.destroy();
  }
}

/**
 * Build a non-OK response body: Status byte + u16-length-prefixed
 * UTF-8 reason string.
 */
function errBody(status: Status, reason: string): Uint8Array {
  const w = new Writer();
  w.writeUint8(status);
  w.writeShortString(reason);
  return w.toBytes();
}

describe("Client", () => {
  let broker: MockBroker;
  let client: Client | null = null;

  beforeEach(async () => {
    broker = new MockBroker();
    await broker.start();
  });

  afterEach(async () => {
    if (client !== null) {
      await client.close();
      client = null;
    }
    await broker.stop();
  });

  it("publish returns the broker-assigned offset", async () => {
    broker.setTopic("events", 4);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const r1 = await client.publish("events", { key: "user-42", value: "hello" });
    expect(r1.topic).toBe("events");
    expect(r1.partition).toBeGreaterThanOrEqual(0);
    expect(r1.partition).toBeLessThan(4);
    expect(r1.offset).toBe(0n);
    const r2 = await client.publish("events", { key: "user-42", value: "again" });
    expect(r2.partition).toBe(r1.partition); // same key → same partition
    expect(r2.offset).toBe(1n);
  });

  it("publish respects explicit partition parameter", async () => {
    broker.setTopic("events", 4);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const r = await client.publish("events", { value: "pinned", partition: 2 });
    expect(r.partition).toBe(2);
  });

  it("metadata caches partition count across calls", async () => {
    broker.setTopic("events", 8);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const first = await client.metadata("events");
    expect(first.partitionCount).toBe(8);
    // Break the mock's data — if we were not caching, the second
    // call would read the updated value.
    broker.setTopic("events", 999);
    const second = await client.metadata("events");
    expect(second.partitionCount).toBe(8);
  });

  it("metadata surfaces UnknownTopicError on a missing topic", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.metadata("ghost")).rejects.toBeInstanceOf(UnknownTopicError);
  });

  it("highWater reflects published offset count", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.publish("events", { partition: 0, value: "a" });
    await client.publish("events", { partition: 0, value: "b" });
    const hw = await client.highWater("events", 0);
    expect(hw).toBe(2n);
  });

  it("createTopic succeeds and allows subsequent publish", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.createTopic({ name: "fresh", partitionCount: 2 });
    const r = await client.publish("fresh", { partition: 0, value: "x" });
    expect(r.offset).toBe(0n);
  });

  it("createTopic surfaces TopicExistsError on duplicate", async () => {
    broker.setTopic("already", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.createTopic({ name: "already" })).rejects.toBeInstanceOf(TopicExistsError);
  });

  it("clusterStatus returns the broker's Raft leader view", async () => {
    broker.clusterStatus = {
      nodeID: "node-2",
      isLeader: false,
      leaderID: "node-1",
      leaderAddr: "10.0.0.1:9094",
    };
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const got = await client.clusterStatus();
    expect(got.nodeID).toBe("node-2");
    expect(got.isLeader).toBe(false);
    expect(got.leaderID).toBe("node-1");
    expect(got.leaderAddr).toBe("10.0.0.1:9094");
  });

  it("clusterMembers returns the current Raft voter roster", async () => {
    broker.clusterMembers = [
      { id: "node-1", addr: "10.0.0.1:9094" },
      { id: "node-2", addr: "10.0.0.2:9094" },
      { id: "node-3", addr: "10.0.0.3:9094" },
    ];
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const members = await client.clusterMembers();
    expect(members.map((m) => m.id)).toEqual(["node-1", "node-2", "node-3"]);
    expect(members[1]?.addr).toBe("10.0.0.2:9094");
  });

  it("fetchSegmentChunk reads the requested byte range from a segment file", async () => {
    const file = new TextEncoder().encode("HOLOCRON-segment-payload-bytes-go-here");
    broker.setSegmentFile("events", 0, 1000n, SegmentKind.Log, file);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const got = await client.fetchSegmentChunk({
      topic: "events",
      partition: 0,
      base: 1000n,
      kind: SegmentKind.Log,
      offset: 0n,
      maxBytes: 8,
    });
    expect(new TextDecoder().decode(got)).toBe("HOLOCRON");
    expect(broker.fetchSegmentChunkCalls[0]?.maxBytes).toBe(8);
  });

  it("fetchSegmentChunk at EOF returns an empty chunk", async () => {
    const file = new TextEncoder().encode("abcd");
    broker.setSegmentFile("events", 0, 1000n, SegmentKind.Log, file);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const got = await client.fetchSegmentChunk({
      topic: "events",
      partition: 0,
      base: 1000n,
      kind: SegmentKind.Log,
      offset: 4n,
      maxBytes: 1024,
    });
    expect(got).toHaveLength(0);
  });

  it("listSegments returns the manifest in ascending base-offset order", async () => {
    broker.setSegments("events", 0, [
      { base: 0n, logSize: 1024n * 1024n, idxSize: 4096n },
      { base: 1000n, logSize: 1024n * 1024n, idxSize: 4096n },
      { base: 2000n, logSize: 32n * 1024n, idxSize: 512n },
    ]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const segments = await client.listSegments("events", 0);
    expect(segments.map((s) => s.base)).toEqual([0n, 1000n, 2000n]);
    // The highest-base entry is the active segment — partial logSize.
    expect(segments[2]?.logSize).toBe(32n * 1024n);
  });

  it("listSegments on an unknown (topic, partition) returns an empty manifest", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const segments = await client.listSegments("ghost", 0);
    expect(segments).toHaveLength(0);
  });

  it("addVoter records the (id, addr) on the leader", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.addVoter("node-4", "10.0.0.4:9094");
    expect(broker.addVoterCalls).toEqual([{ id: "node-4", addr: "10.0.0.4:9094" }]);
  });

  it("addVoter against a follower throws NotLeaderError", async () => {
    broker.voterRpcNotLeader = true;
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.addVoter("node-4", "10.0.0.4:9094")).rejects.toBeInstanceOf(NotLeaderError);
    expect(broker.addVoterCalls).toEqual([]);
  });

  it("removeVoter records the id on the leader", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.removeVoter("node-3");
    expect(broker.removeVoterCalls).toEqual(["node-3"]);
  });

  it("removeVoter against a follower throws NotLeaderError", async () => {
    broker.voterRpcNotLeader = true;
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.removeVoter("node-3")).rejects.toBeInstanceOf(NotLeaderError);
    expect(broker.removeVoterCalls).toEqual([]);
  });

  it("clusterMembers on a single-node cluster returns one voter", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const members = await client.clusterMembers();
    expect(members).toHaveLength(1);
    expect(members[0]?.id).toBe("node-mock");
  });

  it("clusterStatus carries through the self-leader case", async () => {
    broker.clusterStatus = {
      nodeID: "node-1",
      isLeader: true,
      leaderID: "node-1",
      leaderAddr: "10.0.0.1:9094",
    };
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const got = await client.clusterStatus();
    expect(got.isLeader).toBe(true);
    expect(got.nodeID).toBe(got.leaderID);
  });

  it("updateTopicConfig tunes retention and segment size on an existing topic", async () => {
    broker.setTopic("events", 4);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.updateTopicConfig({
      name: "events",
      retentionMs: 14n * 24n * 60n * 60n * 1000n,
      segmentBytes: 256n * 1024n * 1024n,
    });
    const applied = broker.topicConfigUpdates.get("events");
    expect(applied?.retentionMs).toBe(14n * 24n * 60n * 60n * 1000n);
    expect(applied?.segmentBytes).toBe(256n * 1024n * 1024n);
  });

  it("updateTopicConfig surfaces UnknownTopicError on a missing topic", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(
      client.updateTopicConfig({ name: "ghost", retentionMs: 0n, segmentBytes: 0n }),
    ).rejects.toBeInstanceOf(UnknownTopicError);
  });

  it("deleteTopic removes a topic so subsequent listTopics omits it", async () => {
    broker.setTopic("events", 4);
    broker.setTopic("audit", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.deleteTopic("audit");
    const topics = await client.listTopics();
    expect(topics.map((t) => t.name).sort()).toEqual(["events"]);
  });

  it("deleteTopic surfaces UnknownTopicError on a missing topic", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.deleteTopic("ghost")).rejects.toBeInstanceOf(UnknownTopicError);
  });

  it("listTopics returns every known topic with its partition count", async () => {
    broker.setTopic("events", 4);
    broker.setTopic("audit", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const topics = await client.listTopics();
    const byName = new Map(topics.map((t) => [t.name, t]));
    expect(byName.get("events")?.partitionCount).toBe(4);
    expect(byName.get("audit")?.partitionCount).toBe(1);
  });

  it("listTopics on an empty broker returns an empty list", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const topics = await client.listTopics();
    expect(topics).toHaveLength(0);
  });

  it("listGroups returns every known group with its subscription and counts", async () => {
    broker.setGroup("analytics", 7, 3, ["events", "audit"]);
    broker.setGroup("backfill", 1, 1, ["events"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const groups = await client.listGroups();
    const byName = new Map(groups.map((g) => [g.name, g]));
    expect(byName.get("analytics")?.generation).toBe(7);
    expect(byName.get("analytics")?.memberCount).toBe(3);
    expect([...(byName.get("analytics")?.topics ?? [])]).toEqual(["events", "audit"]);
    expect(byName.get("backfill")?.generation).toBe(1);
    expect(byName.get("backfill")?.memberCount).toBe(1);
    expect([...(byName.get("backfill")?.topics ?? [])]).toEqual(["events"]);
  });

  it("listGroups on an empty broker returns an empty list", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const groups = await client.listGroups();
    expect(groups).toHaveLength(0);
  });

  it("listGroupOffsets returns every (topic, partition) cursor with committed + highWater", async () => {
    broker.setGroupOffsets("analytics", [
      { topic: "events", partition: 0, committed: 1000n, highWater: 1000n },
      { topic: "events", partition: 1, committed: 950n, highWater: 1000n },
      { topic: "audit", partition: 0, committed: -1n, highWater: 42n },
    ]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const entries = await client.listGroupOffsets("analytics");
    expect(entries).toHaveLength(3);
    const [caughtUp, lagging, fresh] = entries;
    if (caughtUp === undefined || lagging === undefined || fresh === undefined) {
      throw new Error("expected 3 entries");
    }
    // Caught up: lag = 0
    expect(caughtUp.highWater - caughtUp.committed).toBe(0n);
    // Lagging: lag = 50
    expect(lagging.highWater - lagging.committed).toBe(50n);
    // Never committed: committed is -1n (NoOffset); highWater carries the real position.
    expect(fresh.committed).toBe(-1n);
    expect(fresh.highWater).toBe(42n);
  });

  it("listGroupOffsets on an unknown group returns an empty list", async () => {
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const entries = await client.listGroupOffsets("ghost");
    expect(entries).toHaveLength(0);
  });

  it("deleteGroup removes a group so subsequent listGroups omits it", async () => {
    broker.setGroup("analytics", 7, 3, ["events"]);
    broker.setGroup("backfill", 1, 1, ["events"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.deleteGroup("backfill");
    const groups = await client.listGroups();
    expect(groups.map((g) => g.name).sort()).toEqual(["analytics"]);
  });

  it("describeGroup returns full per-member detail for the named group", async () => {
    broker.setGroupDetail("analytics", {
      generation: 7,
      topics: ["events", "audit"],
      members: [
        {
          memberID: "m-1",
          partitions: [
            { topic: "events", partition: 0 },
            { topic: "events", partition: 1 },
          ],
        },
        { memberID: "m-2", partitions: [{ topic: "audit", partition: 0 }] },
      ],
    });
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const got = await client.describeGroup("analytics");
    expect(got.name).toBe("analytics");
    expect(got.generation).toBe(7);
    expect([...got.topics]).toEqual(["events", "audit"]);
    expect(got.members).toHaveLength(2);
    expect(got.members[0]?.memberID).toBe("m-1");
    expect(got.members[0]?.partitions.map((p) => p.partition)).toEqual([0, 1]);
    expect(got.members[1]?.memberID).toBe("m-2");
    expect(got.members[1]?.partitions[0]?.topic).toBe("audit");
  });

  it("joinGroup receives assigned member-id, generation, and assignments", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    // First join with empty memberID — broker assigns one.
    const r1 = await client.joinGroup({ group: "analytics", topics: ["events"] });
    expect(r1.memberID).toMatch(/^m-\d+$/);
    expect(r1.generation).toBe(1);
    expect(r1.assignments).toHaveLength(2);
    expect(r1.assignments.map((a) => a.partition).sort()).toEqual([0, 1]);
    // Every partition has no prior commit → -1n sentinel.
    for (const a of r1.assignments) {
      expect(a.committedOffset).toBe(-1n);
    }

    // Rejoin with the SAME memberID — keeps the identity, bumps generation.
    const r2 = await client.joinGroup({
      group: "analytics",
      memberID: r1.memberID,
      topics: ["events"],
    });
    expect(r2.memberID).toBe(r1.memberID);
    expect(r2.generation).toBe(2);
  });

  it("joinGroup carries forward committed offsets", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.commit({ group: "analytics", topic: "events", partition: 0, offset: 42n });
    const r = await client.joinGroup({ group: "analytics", topics: ["events"] });
    const p0 = r.assignments.find((a) => a.partition === 0);
    const p1 = r.assignments.find((a) => a.partition === 1);
    expect(p0?.committedOffset).toBe(42n);
    expect(p1?.committedOffset).toBe(-1n);
  });

  it("heartbeat signals rebalanceNeeded when the broker flips it", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const r1 = await client.heartbeat({ group: "g", memberID: "m1", generation: 1 });
    expect(r1.rebalanceNeeded).toBe(false);
    broker.nextHeartbeatRebalance = true;
    const r2 = await client.heartbeat({ group: "g", memberID: "m1", generation: 1 });
    expect(r2.rebalanceNeeded).toBe(true);
  });

  it("leaveGroup lets the broker reclaim the member's slot immediately", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    expect(broker.didLeave("analytics", "m1")).toBe(false);
    await client.leaveGroup({ group: "analytics", memberID: "m1" });
    expect(broker.didLeave("analytics", "m1")).toBe(true);
  });

  it("commit persists an offset for the (group, topic, partition) triple", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.commit({
      group: "analytics",
      topic: "events",
      partition: 1,
      offset: 500n,
    });
    expect(broker.commitFor("analytics", "events", 1)).toBe(500n);
    // A second commit on the same triple overwrites.
    await client.commit({
      group: "analytics",
      topic: "events",
      partition: 1,
      offset: 501n,
    });
    expect(broker.commitFor("analytics", "events", 1)).toBe(501n);
    // Different partition gets its own slot.
    await client.commit({
      group: "analytics",
      topic: "events",
      partition: 0,
      offset: 42n,
    });
    expect(broker.commitFor("analytics", "events", 0)).toBe(42n);
    expect(broker.commitFor("analytics", "events", 1)).toBe(501n);
  });

  it("uses a custom Partitioner when supplied", async () => {
    broker.setTopic("events", 4);
    const fixed: DefaultPartitioner & { partition: () => number } = Object.assign(
      new DefaultPartitioner(),
      { partition: () => 3 },
    );
    client = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      partitioner: fixed,
    });
    const r = await client.publish("events", { key: "whatever", value: "pinned" });
    expect(r.partition).toBe(3);
  });

  it("publishBatch lands records at consecutive offsets from baseOffset", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const r = await client.publishBatch(
      "events",
      [{ value: "one" }, { value: "two" }, { value: "three" }],
      0,
    );
    expect(r.partition).toBe(0);
    expect(r.baseOffset).toBe(0n);
    expect(r.count).toBe(3);
    // Next publish on the same partition lands at offset 3.
    const next = await client.publish("events", { value: "four", partition: 0 });
    expect(next.offset).toBe(3n);
  });

  it("publishBatch rejects an empty input array", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await expect(client.publishBatch("events", [], 0)).rejects.toThrow(/empty inputs/);
  });

  it("fetch returns records previously published on the same partition", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.publish("events", { partition: 0, key: "k1", value: "v1" });
    await client.publish("events", { partition: 0, key: "k2", value: "v2" });
    const result = await client.fetch("events", 0, { fromOffset: 0n, maxRecords: 10 });
    expect(result.partition).toBe(0);
    expect(result.codec).toBe(Codec.None);
    expect(result.records).toHaveLength(2);
    const r0 = result.records[0];
    const r1 = result.records[1];
    if (r0 === undefined || r1 === undefined) {
      throw new Error("missing records");
    }
    expect(new TextDecoder().decode(r0.value)).toBe("v1");
    expect(new TextDecoder().decode(r1.value)).toBe("v2");
    expect(r0.offset).toBe(0n);
    expect(r1.offset).toBe(1n);
  });

  it("fetch from fromOffset skips earlier records", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    for (let i = 0; i < 5; i++) {
      await client.publish("events", { partition: 0, value: `v${i}` });
    }
    const result = await client.fetch("events", 0, { fromOffset: 3n, maxRecords: 10 });
    expect(result.records).toHaveLength(2);
    const first = result.records[0];
    if (first === undefined) {
      throw new Error("missing record");
    }
    expect(first.offset).toBe(3n);
  });

  it("fetch returns an empty record list at the tail", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    const result = await client.fetch("events", 0, { fromOffset: 100n });
    expect(result.records).toHaveLength(0);
  });

  it("fetch forwards acceptCodec to the broker (default None, opt-in LZ4)", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.fetch("events", 0, { fromOffset: 0n });
    await client.fetch("events", 0, { fromOffset: 0n, acceptCodec: Codec.LZ4 });
    expect(broker.fetches.map((f) => f.acceptCodec)).toEqual([Codec.None, Codec.LZ4]);
  });

  it("subscribe forwards acceptCodec on every inner fetch", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.publish("events", { partition: 0, value: "a" });

    for await (const _rec of client.subscribe("events", 0, {
      fromOffset: 0n,
      stopAtHighWater: true,
      acceptCodec: Codec.LZ4,
    })) {
      // drain
    }
    // At least one inner fetch happened, and every observed one asked for LZ4.
    expect(broker.fetches.length).toBeGreaterThan(0);
    for (const f of broker.fetches) {
      expect(f.acceptCodec).toBe(Codec.LZ4);
    }
  });

  it("subscribe yields records then stops at the high-water mark", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    await client.publish("events", { partition: 0, value: "a" });
    await client.publish("events", { partition: 0, value: "b" });
    await client.publish("events", { partition: 0, value: "c" });

    const got: string[] = [];
    for await (const rec of client.subscribe("events", 0, {
      fromOffset: 0n,
      stopAtHighWater: true,
    })) {
      got.push(new TextDecoder().decode(rec.value));
    }
    expect(got).toEqual(["a", "b", "c"]);
  });

  it("idempotent publish stamps producer-id + per-partition sequence headers", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      idempotent: true,
    });
    expect(client.isIdempotent).toBe(true);

    await client.publish("events", { partition: 0, value: "a" });
    await client.publish("events", { partition: 0, value: "b" });
    await client.publish("events", { partition: 1, value: "c" });

    const p0 = broker.recordsFor("events", 0);
    const p1 = broker.recordsFor("events", 1);
    expect(p0).toHaveLength(2);
    expect(p1).toHaveLength(1);

    // Every record carries both headers.
    for (const rec of [...p0, ...p1]) {
      const id = rec.headers.find((h) => h.key === HeaderProducerID);
      const seq = rec.headers.find((h) => h.key === HeaderProducerSeq);
      expect(id).toBeDefined();
      expect(seq).toBeDefined();
      // ID shape: 32 hex chars.
      expect(new TextDecoder().decode(id?.value)).toMatch(/^[0-9a-f]{32}$/);
      // Seq shape: 8 bytes big-endian.
      expect(seq?.value.length).toBe(8);
    }

    // Partition 0 should see seqs [0, 1]; partition 1 sees [0].
    const seq = (rec: { headers: readonly { key: string; value: Uint8Array }[] }): bigint => {
      const h = rec.headers.find((hh) => hh.key === HeaderProducerSeq);
      if (h === undefined) {
        throw new Error("no seq header");
      }
      return new DataView(h.value.buffer, h.value.byteOffset, h.value.byteLength).getBigUint64(
        0,
        false,
      );
    };
    expect(seq(p0[0] ?? { headers: [] })).toBe(0n);
    expect(seq(p0[1] ?? { headers: [] })).toBe(1n);
    expect(seq(p1[0] ?? { headers: [] })).toBe(0n);

    // ID is stable across publishes and across partitions.
    const ids = new Set(
      [...p0, ...p1].map((rec) =>
        new TextDecoder().decode(rec.headers.find((h) => h.key === HeaderProducerID)?.value),
      ),
    );
    expect(ids.size).toBe(1);
  });

  it("non-idempotent publish does not stamp headers", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    expect(client.isIdempotent).toBe(false);
    await client.publish("events", { partition: 0, value: "a" });
    const rec = broker.recordsFor("events", 0)[0];
    expect(rec?.headers).toHaveLength(0);
  });

  it("idempotent publishBatch stamps a run of consecutive sequences", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      idempotent: true,
    });
    await client.publishBatch("events", [{ value: "a" }, { value: "b" }, { value: "c" }], 0);
    const seqs = broker.recordsFor("events", 0).map((rec) => {
      const h = rec.headers.find((hh) => hh.key === HeaderProducerSeq);
      if (h === undefined) {
        throw new Error("missing seq header");
      }
      return new DataView(h.value.buffer, h.value.byteOffset, h.value.byteLength).getBigUint64(
        0,
        false,
      );
    });
    expect(seqs).toEqual([0n, 1n, 2n]);
  });

  it("lingerMs coalesces concurrent publishes into one batch", async () => {
    broker.setTopic("events", 1);
    const c = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      lingerMs: 20,
    });
    client = c;
    // Fire 5 publishes in quick succession; the linger window
    // (20 ms) catches all of them.
    const results = await Promise.all(
      Array.from({ length: 5 }, (_, i) => c.publish("events", { partition: 0, value: `v${i}` })),
    );
    expect(results.map((r) => r.offset)).toEqual([0n, 1n, 2n, 3n, 4n]);
    // All 5 records present on the broker side.
    expect(broker.recordsFor("events", 0)).toHaveLength(5);
  });

  it("lingerMaxRecords flushes the batch early", async () => {
    broker.setTopic("events", 1);
    const c = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      // Window is long enough that we'd normally wait,
      // but the cap forces an immediate flush at 3 records.
      lingerMs: 500,
      lingerMaxRecords: 3,
    });
    client = c;
    const started = Date.now();
    const results = await Promise.all(
      Array.from({ length: 3 }, (_, i) => c.publish("events", { partition: 0, value: `v${i}` })),
    );
    const elapsed = Date.now() - started;
    expect(results.map((r) => r.offset)).toEqual([0n, 1n, 2n]);
    // Early flush means well under the 500 ms window.
    expect(elapsed).toBeLessThan(200);
  });

  it("linger + idempotent stamps consecutive sequences in the batch", async () => {
    broker.setTopic("events", 1);
    const c = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      lingerMs: 20,
      idempotent: true,
    });
    client = c;
    await Promise.all(
      Array.from({ length: 4 }, (_, i) => c.publish("events", { partition: 0, value: `v${i}` })),
    );
    const seqs = broker.recordsFor("events", 0).map((rec) => {
      const h = rec.headers.find((hh) => hh.key === HeaderProducerSeq);
      if (h === undefined) {
        throw new Error("missing seq header");
      }
      return new DataView(h.value.buffer, h.value.byteOffset, h.value.byteLength).getBigUint64(
        0,
        false,
      );
    });
    expect(seqs).toEqual([0n, 1n, 2n, 3n]);
  });

  it("close flushes pending linger batches", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({
      host: "127.0.0.1",
      port: broker.boundPort,
      lingerMs: 5000, // long window on purpose
    });
    // Fire-and-track-promise so close() can race the linger.
    const inFlight = client.publish("events", { partition: 0, value: "x" });
    await client.close();
    const r = await inFlight;
    client = null; // tell afterEach we handled it
    expect(r.offset).toBe(0n);
  });

  it("subscribe honors AbortSignal between records", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    for (let i = 0; i < 5; i++) {
      await client.publish("events", { partition: 0, value: `v${i}` });
    }
    const ac = new AbortController();
    const seen: bigint[] = [];
    for await (const rec of client.subscribe("events", 0, {
      fromOffset: 0n,
      signal: ac.signal,
      stopAtHighWater: true,
    })) {
      seen.push(rec.offset);
      if (seen.length === 2) {
        ac.abort();
      }
    }
    // We aborted immediately after the second record so the loop
    // stops without yielding the remaining three.
    expect(seen).toEqual([0n, 1n]);
  });
});
