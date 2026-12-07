/**
 * ConsumerGroupSession tests — drive the session against the mock
 * broker from `client.test.ts`'s pattern. The session's background
 * heartbeat loop can race the test's teardown, so each test uses
 * `heartbeatMaxWaitMs: 50` (short poll) and explicit `await session.close()`
 * to drain cleanly.
 */

import * as net from "node:net";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Client } from "../src/client.js";
import { ConsumerGroupSession } from "../src/consumer-group.js";
import type { WireRecord } from "../src/wire.js";
import {
  Codec,
  OpCode,
  Status,
  Writer,
  decodeCommitRequest,
  decodeFetchRequest,
  decodeFrame,
  decodeHandshakeRequest,
  decodeHeartbeatRequest,
  decodeJoinGroupRequest,
  decodeLeaveGroupRequest,
  encodeFetchResponse,
  encodeFrame,
  encodeHandshakeResponse,
  encodeHeartbeatResponse,
  encodeJoinGroupResponse,
} from "../src/wire.js";

interface Assignment {
  readonly topic: string;
  readonly partition: number;
  readonly committedOffset: bigint;
}

class MockGroupBroker {
  private server: net.Server;
  private port = 0;
  private readonly connections: net.Socket[] = [];
  /** Partition count per topic for synthesizing assignments. */
  private partitionCounts = new Map<string, number>();
  /** Current generation per group. */
  private readonly generations = new Map<string, number>();
  /** Leave-group observations, "group#memberID". */
  readonly leaveCalls = new Set<string>();
  /** Join-group observations (counting calls per member for rejoin assertions). */
  readonly joinCalls: Array<{ group: string; memberID: string; topics: readonly string[] }> = [];
  /** Commit observations. */
  readonly commits: Array<{ group: string; topic: string; partition: number; offset: bigint }> = [];
  /** Flip to true to make the next heartbeat return rebalanceNeeded=true. */
  nextHeartbeatRebalance = false;
  /**
   * When set, the broker returns this exact assignment list on
   * the next join (otherwise it fabricates from `partitionCounts`).
   */
  nextAssignments: readonly Assignment[] | null = null;
  /** Per-partition record store. Key `topic#partition` → records. */
  private readonly records = new Map<string, WireRecord[]>();
  /** Fetch observations. */
  readonly fetches: Array<{
    topic: string;
    partition: number;
    fromOffset: bigint;
    acceptCodec: Codec;
  }> = [];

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
  }

  /** Seed a partition with records so the next Fetch returns them. */
  setRecords(topic: string, partition: number, values: readonly string[]): void {
    const recs: WireRecord[] = values.map((v, i) => ({
      offset: BigInt(i),
      timestamp: 0n,
      key: new Uint8Array(),
      value: new TextEncoder().encode(v),
      headers: [],
    }));
    this.records.set(`${topic}#${partition}`, recs);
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
    if (frame.op === OpCode.JoinGroup) {
      const req = decodeJoinGroupRequest(frame.body);
      this.joinCalls.push({ group: req.group, memberID: req.memberID, topics: req.topics });
      const generation = (this.generations.get(req.group) ?? 0) + 1;
      this.generations.set(req.group, generation);
      const memberID = req.memberID === "" ? `m-${generation}` : req.memberID;
      let assignments: Assignment[];
      if (this.nextAssignments !== null) {
        assignments = [...this.nextAssignments];
        this.nextAssignments = null;
      } else {
        assignments = [];
        for (const topic of req.topics) {
          const pc = this.partitionCounts.get(topic) ?? 1;
          for (let p = 0; p < pc; p++) {
            assignments.push({ topic, partition: p, committedOffset: -1n });
          }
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
      decodeHeartbeatRequest(frame.body);
      const rebalance = this.nextHeartbeatRebalance;
      this.nextHeartbeatRebalance = false;
      const body = new Uint8Array([
        Status.OK,
        ...encodeHeartbeatResponse({ rebalanceNeeded: rebalance }),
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
    if (frame.op === OpCode.Commit) {
      const req = decodeCommitRequest(frame.body);
      this.commits.push({
        group: req.group,
        topic: req.topic,
        partition: req.partition,
        offset: req.offset,
      });
      sock.write(encodeFrame({ op: OpCode.Commit, body: new Uint8Array([Status.OK]) }));
      return;
    }
    if (frame.op === OpCode.Fetch) {
      const req = decodeFetchRequest(frame.body);
      this.fetches.push({
        topic: req.topic,
        partition: req.partition,
        fromOffset: req.fromOffset,
        acceptCodec: req.acceptCodec,
      });
      const key = `${req.topic}#${req.partition}`;
      const all = this.records.get(key) ?? [];
      const from = Number(req.fromOffset);
      const slice = all.slice(from, from + req.maxRecords);
      const body = new Uint8Array([
        Status.OK,
        ...encodeFetchResponse({ codec: Codec.None, records: slice }),
      ]);
      sock.write(encodeFrame({ op: OpCode.Fetch, body }));
      return;
    }
    // Drain any other op we don't model with a bare OK — useful so
    // a stray highWater / fetch from a future test doesn't lock up
    // the socket.
    const w = new Writer();
    w.writeUint8(Status.OK);
    void Codec; // keep the import alive for future test extension
    sock.write(encodeFrame({ op: frame.op, body: w.toBytes() }));
  }
}

/**
 * Wait for `predicate` to return true, polling every 10 ms up to
 * `timeoutMs`. Throws on timeout. Used to synchronise against the
 * session's background heartbeat loop without coupling the test
 * to a fixed sleep.
 */
async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error("waitFor: timed out");
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

describe("ConsumerGroupSession", () => {
  let broker: MockGroupBroker;
  let client: Client | null = null;
  let session: ConsumerGroupSession | null = null;

  beforeEach(async () => {
    broker = new MockGroupBroker();
    await broker.start();
  });

  afterEach(async () => {
    if (session !== null) {
      await session.close();
      session = null;
    }
    if (client !== null) {
      await client.close();
      client = null;
    }
    await broker.stop();
  });

  it("start() joins the group and surfaces memberID, generation, assignments", async () => {
    broker.setTopic("events", 3);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    expect(session.memberID).toMatch(/^m-\d+$/);
    expect(session.generation).toBe(1);
    expect(session.assignments).toHaveLength(3);
    expect(session.assignments.map((a) => a.partition).sort()).toEqual([0, 1, 2]);
  });

  it("commit() pre-fills the session's group", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    await session.commit("events", 0, 42n);
    const commit = broker.commits[broker.commits.length - 1];
    expect(commit).toEqual({ group: "analytics", topic: "events", partition: 0, offset: 42n });
  });

  it("rebalance signal from heartbeat triggers rejoin + onRebalance callback", async () => {
    broker.setTopic("events", 2);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const observed: Array<readonly Assignment[]> = [];
    session.onRebalance((a) => {
      observed.push(a as readonly Assignment[]);
    });
    // Rig the next join to return a different assignment shape.
    broker.nextAssignments = [{ topic: "events", partition: 0, committedOffset: 100n }];
    // And the next heartbeat flips the rebalance flag.
    broker.nextHeartbeatRebalance = true;

    await waitFor(() => observed.length > 0);
    // Generation bumped.
    expect(session.generation).toBeGreaterThan(1);
    // Assignments updated.
    expect(session.assignments).toHaveLength(1);
    expect(session.assignments[0]?.committedOffset).toBe(100n);
    // Callback saw the new assignments.
    expect(observed[0]).toEqual(session.assignments);
  });

  it("close() calls leaveGroup on the broker", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const memberID = session.memberID;
    await session.close();
    session = null; // tell afterEach we handled it
    expect(broker.leaveCalls.has(`analytics#${memberID}`)).toBe(true);
  });

  it("close() is idempotent", async () => {
    broker.setTopic("events", 1);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    await session.close();
    await session.close(); // second call must not throw
    session = null;
  });

  it("consume() calls handler per record and commits after each", async () => {
    broker.setTopic("events", 2);
    broker.setRecords("events", 0, ["a", "b", "c"]);
    broker.setRecords("events", 1, ["x", "y"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const seen: Array<{ partition: number; value: string }> = [];
    await session.consume({
      handler: (rec, ctx) => {
        seen.push({ partition: ctx.partition, value: new TextDecoder().decode(rec.value) });
      },
      stopAtHighWater: true,
      maxWaitMs: 10,
    });
    expect(seen).toHaveLength(5);
    // Partition 0 records arrive in order.
    expect(seen.filter((s) => s.partition === 0).map((s) => s.value)).toEqual(["a", "b", "c"]);
    expect(seen.filter((s) => s.partition === 1).map((s) => s.value)).toEqual(["x", "y"]);
    // Commits happened for every record, with offsets matching.
    const p0commits = broker.commits.filter((c) => c.partition === 0).map((c) => c.offset);
    const p1commits = broker.commits.filter((c) => c.partition === 1).map((c) => c.offset);
    expect(p0commits).toEqual([0n, 1n, 2n]);
    expect(p1commits).toEqual([0n, 1n]);
  });

  it("consume() stops on handler throw and does NOT commit the throwing record", async () => {
    broker.setTopic("events", 1);
    broker.setRecords("events", 0, ["ok", "boom", "never"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const seen: string[] = [];
    await expect(
      session.consume({
        handler: (rec) => {
          const v = new TextDecoder().decode(rec.value);
          seen.push(v);
          if (v === "boom") {
            throw new Error("handler blew up");
          }
        },
        stopAtHighWater: true,
        maxWaitMs: 10,
      }),
    ).rejects.toThrow("handler blew up");
    // Handler saw up to and including the thrower; the next record was skipped.
    expect(seen).toEqual(["ok", "boom"]);
    // Only the first record committed. The thrower rolls back.
    const offsets = broker.commits.filter((c) => c.partition === 0).map((c) => c.offset);
    expect(offsets).toEqual([0n]);
  });

  it("consume() with stopAtHighWater exits cleanly on an empty pass", async () => {
    broker.setTopic("events", 1);
    // No records seeded — fetches return empty.
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const seen: WireRecord[] = [];
    await session.consume({
      handler: (rec) => {
        seen.push(rec);
      },
      stopAtHighWater: true,
      maxWaitMs: 10,
    });
    expect(seen).toHaveLength(0);
  });

  it("consume() exits when the AbortSignal is aborted", async () => {
    broker.setTopic("events", 1);
    broker.setRecords("events", 0, ["a", "b", "c"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const controller = new AbortController();
    const seen: string[] = [];
    await session.consume({
      handler: (rec) => {
        seen.push(new TextDecoder().decode(rec.value));
        if (seen.length === 1) {
          controller.abort();
        }
      },
      maxWaitMs: 10,
      signal: controller.signal,
    });
    // Handler fired once, abort kicked in before the second record.
    expect(seen).toEqual(["a"]);
  });

  it("consume() forwards acceptCodec on every inner fetch", async () => {
    broker.setTopic("events", 1);
    broker.setRecords("events", 0, ["a"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    await session.consume({
      handler: () => {
        // no-op, we only care about fetch observations
      },
      stopAtHighWater: true,
      maxWaitMs: 10,
      acceptCodec: Codec.LZ4,
    });
    expect(broker.fetches.length).toBeGreaterThan(0);
    for (const f of broker.fetches) {
      expect(f.acceptCodec).toBe(Codec.LZ4);
    }
  });

  it("consume() uses committedOffset + 1 as the starting offset", async () => {
    broker.setTopic("events", 1);
    broker.setRecords("events", 0, ["a", "b", "c", "d"]);
    client = await Client.connect({ host: "127.0.0.1", port: broker.boundPort });
    // Rig the join to hand back a resume cursor at offset 2.
    broker.nextAssignments = [{ topic: "events", partition: 0, committedOffset: 1n }];
    session = await ConsumerGroupSession.start(client, {
      group: "analytics",
      topics: ["events"],
      heartbeatMaxWaitMs: 50,
    });
    const seen: string[] = [];
    await session.consume({
      handler: (rec) => {
        seen.push(new TextDecoder().decode(rec.value));
      },
      stopAtHighWater: true,
      maxWaitMs: 10,
    });
    expect(seen).toEqual(["c", "d"]);
    // First fetch asked for fromOffset=2.
    expect(broker.fetches[0]?.fromOffset).toBe(2n);
  });
});
