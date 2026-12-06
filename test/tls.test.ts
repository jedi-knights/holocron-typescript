/**
 * TLS transport integration test.
 *
 * Spins up an in-process TLS server using the committed self-
 * signed fixture under `test/fixtures/tls/`, dials it with
 * `connectTls`, and verifies the handshake completes and one
 * request/response round-trips. The fixture cert carries SANs
 * for `localhost`, `127.0.0.1`, and `::1` so Node's default
 * hostname-verification accepts the dial target.
 */

import { readFileSync } from "node:fs";
import * as tls from "node:tls";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { HolocronError } from "../src/errors.js";
import { type Transport, connectTls } from "../src/transport.js";
import {
  OpCode,
  Status,
  Writer,
  decodeFrame,
  decodeHandshakeRequest,
  encodeFrame,
  encodeHandshakeResponse,
} from "../src/wire.js";

const CERT_PATH = fileURLToPath(new URL("./fixtures/tls/cert.pem", import.meta.url));
const KEY_PATH = fileURLToPath(new URL("./fixtures/tls/key.pem", import.meta.url));

describe("connectTls", () => {
  let server: tls.Server;
  let port = 0;
  let transport: Transport | null = null;

  beforeEach(async () => {
    const cert = readFileSync(CERT_PATH);
    const key = readFileSync(KEY_PATH);
    server = tls.createServer({ cert, key }, (sock) => {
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
            try {
              decodeHandshakeRequest(parsed.frame.body);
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
          } else {
            // Echo a Metadata response for any other op.
            const w = new Writer();
            w.writeUint8(Status.OK);
            w.writeUint32(7);
            sock.write(encodeFrame({ op: parsed.frame.op, body: w.toBytes() }));
          }
        }
      });
      sock.on("error", () => {
        /* swallow */
      });
    });
    port = await new Promise<number>((resolve) => {
      server.listen(0, "127.0.0.1", () => {
        const addr = server.address();
        if (typeof addr === "string" || addr === null) {
          throw new Error("unexpected address shape");
        }
        resolve(addr.port);
      });
    });
  });

  afterEach(async () => {
    if (transport !== null) {
      await transport.close();
      transport = null;
    }
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it("runs the handshake over TLS and completes a request/response", async () => {
    const ca = readFileSync(CERT_PATH);
    transport = await connectTls({
      host: "127.0.0.1",
      port,
      tls: { ca, servername: "localhost" },
    });
    const resp = await transport.request({ op: OpCode.Metadata, body: new Uint8Array(0) });
    expect(resp.op).toBe(OpCode.Metadata);
    expect(resp.body.length).toBe(5); // status + u32 partitionCount
    expect(resp.body[0]).toBe(Status.OK);
  });

  it("rejects on cert-verification failure (no CA supplied)", async () => {
    // Without the fixture CA in the trust store, Node's default
    // behaviour rejects the self-signed cert.
    await expect(
      connectTls({ host: "127.0.0.1", port, tls: { servername: "localhost" } }),
    ).rejects.toBeInstanceOf(HolocronError);
  });
});
