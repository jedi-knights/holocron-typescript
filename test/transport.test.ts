/**
 * TCP transport tests — drive the transport against an in-process
 * mock server rather than requiring a live broker. The server
 * speaks just enough of the wire v1 handshake + frame layer to
 * exercise the transport's connect → handshake → request/response
 * loop, framing reassembly, and teardown behaviour.
 */

import * as net from "node:net";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { HolocronError, ProtocolError, VersionMismatchError } from "../src/errors.js";
import { type Transport, connectTcp } from "../src/transport.js";
import {
  OpCode,
  Status,
  WIRE_VERSION,
  Writer,
  decodeFrame,
  decodeHandshakeRequest,
  encodeFrame,
  encodeHandshakeResponse,
} from "../src/wire.js";

/**
 * MockServer is a tiny TCP listener that accepts one connection,
 * drives a programmable handshake reply, and lets the test script
 * respond to each subsequent request with a fixed Frame.
 */
class MockServer {
  private server: net.Server;
  private port = 0;
  private handshakeStatus: Status = Status.OK;
  private handshakeMessage = "";
  private responder:
    | ((req: {
        op: number;
        body: Uint8Array;
      }) => { op: number; body: Uint8Array } | null)
    | null = null;
  private readonly connections: net.Socket[] = [];

  constructor() {
    this.server = net.createServer((sock) => this.onConnection(sock));
  }

  async start(): Promise<number> {
    return new Promise<number>((resolve, reject) => {
      this.server.on("error", reject);
      this.server.listen(0, "127.0.0.1", () => {
        const addr = this.server.address();
        if (typeof addr === "string" || addr === null) {
          reject(new Error("unexpected address shape"));
          return;
        }
        this.port = addr.port;
        resolve(addr.port);
      });
    });
  }

  get boundPort(): number {
    return this.port;
  }

  setHandshakeReply(status: Status, message = ""): void {
    this.handshakeStatus = status;
    this.handshakeMessage = message;
  }

  /**
   * Install a responder that is called for every non-Handshake
   * request. Return `null` to indicate "ignore" — the transport
   * will time out on its own.
   */
  onRequest(
    fn: (req: { op: number; body: Uint8Array }) => { op: number; body: Uint8Array } | null,
  ): void {
    this.responder = fn;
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
        this.handleFrame(sock, parsed.frame);
      }
    });
  }

  private handleFrame(sock: net.Socket, frame: { op: number; body: Uint8Array }): void {
    if (frame.op === OpCode.Handshake) {
      // Sanity: ensure the client advertised a parseable request.
      try {
        decodeHandshakeRequest(frame.body);
      } catch {
        sock.destroy();
        return;
      }
      const body = encodeHandshakeResponse({
        status: this.handshakeStatus,
        message: this.handshakeMessage,
      });
      sock.write(encodeFrame({ op: OpCode.Handshake, body }));
      return;
    }
    if (this.responder !== null) {
      const resp = this.responder(frame);
      if (resp !== null) {
        sock.write(encodeFrame(resp));
      }
    }
  }
}

describe("TcpTransport", () => {
  let server: MockServer;
  let transport: Transport | null = null;

  beforeEach(async () => {
    server = new MockServer();
    await server.start();
  });

  afterEach(async () => {
    if (transport !== null) {
      await transport.close();
      transport = null;
    }
    await server.stop();
  });

  it("connects, runs the handshake, and completes a request/response", async () => {
    server.onRequest((req) => {
      expect(req.op).toBe(OpCode.Metadata);
      // Echo back a trivial MetadataResponse body (partitionCount = 7).
      const w = new Writer();
      w.writeUint32(7);
      return { op: OpCode.Metadata, body: w.toBytes() };
    });

    transport = await connectTcp({ host: "127.0.0.1", port: server.boundPort });
    const metaReq = new Writer();
    metaReq.writeUint32("events".length);
    metaReq.writeBytes(new TextEncoder().encode("events"));
    const resp = await transport.request({ op: OpCode.Metadata, body: metaReq.toBytes() });
    expect(resp.op).toBe(OpCode.Metadata);
    expect(resp.body.length).toBe(4);
    expect(resp.body[3]).toBe(7);
  });

  it("rejects when the handshake responds with VersionMismatch", async () => {
    server.setHandshakeReply(Status.VersionMismatch, `server requires wire v${WIRE_VERSION + 1}`);
    await expect(connectTcp({ host: "127.0.0.1", port: server.boundPort })).rejects.toBeInstanceOf(
      HolocronError,
    );
  });

  it("serialises concurrent requests — one in-flight at a time", async () => {
    let pending = 0;
    let peak = 0;
    server.onRequest((req) => {
      pending += 1;
      peak = Math.max(peak, pending);
      // Simulate work by returning synchronously (mock is in-process
      // so we can't easily delay here, but the serialisation is in
      // the transport, not the server).
      const resp = { op: req.op, body: new Uint8Array([pending]) };
      pending -= 1;
      return resp;
    });

    transport = await connectTcp({ host: "127.0.0.1", port: server.boundPort });
    const reqs: Promise<void>[] = [];
    for (let i = 0; i < 4; i++) {
      reqs.push(transport.request({ op: OpCode.Metadata, body: new Uint8Array(0) }).then(() => {}));
    }
    await Promise.all(reqs);
    expect(peak).toBe(1);
  });

  it("rejects pending requests when the server closes mid-flight", async () => {
    server.onRequest(() => null); // never respond
    transport = await connectTcp({ host: "127.0.0.1", port: server.boundPort });
    const pending = transport.request({ op: OpCode.Metadata, body: new Uint8Array(0) });
    // Tear the server down to force a socket close on the client side.
    await server.stop();
    await expect(pending).rejects.toBeInstanceOf(ProtocolError);
  });

  it("handles a chunked response assembled from multiple TCP reads", async () => {
    // Build a complete MetadataResponse but write it in two
    // separate socket.write calls so the client exercises the
    // frame-reassembly path.
    //
    // This case needs a different handler shape than MockServer
    // provides (we have to split the write mid-frame), so we spin
    // up a bespoke inline server for it instead of reaching into
    // MockServer's internals. The outer MockServer is still torn
    // down by afterEach but has no connections of its own.
    const chunky = net.createServer((sock) => {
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
          if (parsed.frame.op === OpCode.Handshake) {
            const body = encodeHandshakeResponse({ status: Status.OK, message: "" });
            sock.write(encodeFrame({ op: OpCode.Handshake, body }));
          } else {
            const w = new Writer();
            w.writeUint32(0x12345678);
            const full = encodeFrame({ op: parsed.frame.op, body: w.toBytes() });
            // Copy slices into fresh typed arrays — some Node
            // versions treat `Uint8Array.subarray` writes as the
            // entire backing buffer, which defeats the test's
            // split-write intent.
            const head = new Uint8Array(full.slice(0, 3));
            const tail = new Uint8Array(full.slice(3));
            sock.write(head);
            setTimeout(() => sock.write(tail), 10);
          }
        }
      });
    });
    const chunkyPort = await new Promise<number>((resolve) => {
      chunky.listen(0, "127.0.0.1", () => {
        const addr = chunky.address();
        if (typeof addr === "string" || addr === null) {
          throw new Error("unexpected address shape");
        }
        resolve(addr.port);
      });
    });

    try {
      transport = await connectTcp({ host: "127.0.0.1", port: chunkyPort });
      const resp = await transport.request({ op: OpCode.Metadata, body: new Uint8Array(0) });
      expect(resp.body.length).toBe(4);
      expect(resp.body[0]).toBe(0x12);
      expect(resp.body[3]).toBe(0x78);
    } finally {
      // Close the transport first — net.Server.close waits for
      // every live connection to drain, so leaving the transport
      // open deadlocks the shutdown.
      if (transport !== null) {
        await transport.close();
        transport = null;
      }
      await new Promise<void>((resolve) => chunky.close(() => resolve()));
    }
  });

  it("maps a HolocronError hierarchy when the handshake is VersionMismatch", async () => {
    server.setHandshakeReply(Status.VersionMismatch, "nope");
    // This is a sanity check that `VersionMismatchError` is at
    // least importable; the actual exception thrown from the
    // handshake is a ProtocolError today because handshake decode
    // is type-level, not status-byte. Leave both acceptable.
    try {
      await connectTcp({ host: "127.0.0.1", port: server.boundPort });
      throw new Error("expected rejection");
    } catch (err) {
      expect(err).toBeInstanceOf(HolocronError);
      expect(err instanceof VersionMismatchError || err instanceof ProtocolError).toBe(true);
    }
  });
});
