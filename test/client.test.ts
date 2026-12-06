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
import { TopicExistsError, UnknownTopicError } from "../src/errors.js";
import { DefaultPartitioner } from "../src/partitioner.js";
import {
  OpCode,
  Status,
  Writer,
  decodeCreateTopicRequest,
  decodeFrame,
  decodeHandshakeRequest,
  decodeHighWaterRequest,
  decodeMetadataRequest,
  decodeProduceRequest,
  encodeFrame,
  encodeHandshakeResponse,
  encodeHighWaterResponse,
  encodeMetadataResponse,
  encodeProduceResponse,
} from "../src/wire.js";

class MockBroker {
  private server: net.Server;
  private port = 0;
  private readonly connections: net.Socket[] = [];
  private partitionCounts = new Map<string, number>();
  private highWaters = new Map<string, bigint>(); // key: "topic#partition"
  private nextOffset = new Map<string, bigint>();
  private existingTopics = new Set<string>();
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
      const body = new Uint8Array([Status.OK, ...encodeProduceResponse({ offset })]);
      sock.write(encodeFrame({ op: OpCode.Produce, body }));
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
});
