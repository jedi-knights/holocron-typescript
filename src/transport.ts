/**
 * Network transport for the Holocron wire v1 protocol.
 *
 * `Transport` is the structural interface higher layers (Producer,
 * Consumer, Client) talk to — mock it in tests, swap it for a TLS
 * variant or an in-process bridge without touching the opcode
 * encoders. `TcpTransport` is the shipped implementation; it
 * connects, runs the handshake, and serialises request/response
 * frames strictly in order (one in-flight request per connection,
 * matching the wire v1 contract that has no reqID in the frame
 * envelope).
 */

import * as net from "node:net";
import * as tls from "node:tls";
import { ProtocolError } from "./errors.js";
import {
  CredentialKind,
  type Frame,
  MAX_FRAME_BYTES,
  type OpCode,
  OpCode as OpCodes,
  Status,
  WIRE_VERSION,
  decodeFrame,
  decodeHandshakeResponse,
  encodeFrame,
  encodeHandshakeRequest,
} from "./wire.js";

/**
 * A ready-to-use connection to a Holocron broker. Every method
 * is asynchronous; callers serialise their own request/response
 * interleaving — there is no in-flight queue, matching the wire
 * v1 contract where responses arrive in request order per
 * connection.
 */
export interface Transport {
  /**
   * Send one framed request and wait for the single response
   * frame the broker emits in reply. The response's opcode must
   * match the request's opcode; status-byte handling (if any)
   * is the caller's responsibility — this layer is byte-level.
   */
  request(req: Frame): Promise<Frame>;

  /** Close the underlying socket. Idempotent. */
  close(): Promise<void>;
}

/**
 * Options for `connectTcp`.
 */
export interface TcpTransportOptions {
  readonly host: string;
  readonly port: number;

  /**
   * Credential presented in the handshake. Omit for an anonymous
   * connection (broker must allow it). API-key or JWT shapes are
   * both just `Uint8Array` of opaque bytes.
   */
  readonly credential?: {
    readonly kind: CredentialKind;
    readonly bytes: Uint8Array;
  };

  /**
   * How long to wait for the TCP connect + handshake, in
   * milliseconds. Defaults to 5000. After this deadline, the
   * promise rejects and the socket is torn down.
   */
  readonly connectTimeoutMs?: number;
}

const DEFAULT_CONNECT_TIMEOUT_MS = 5000;

/**
 * Connect to a Holocron broker over TCP, run the handshake, and
 * return a ready-to-use `Transport`. Rejects (and tears down the
 * socket) if the handshake fails or the broker responds with a
 * non-OK status.
 */
export async function connectTcp(opts: TcpTransportOptions): Promise<Transport> {
  const sock = net.createConnection({ host: opts.host, port: opts.port });
  sock.setNoDelay(true);
  const transport = new TcpTransport(sock);
  try {
    await transport.waitConnected(opts.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS);
    await transport.handshake(opts.credential);
  } catch (err) {
    sock.destroy();
    throw err;
  }
  return transport;
}

/**
 * Options for `connectTls`. Extends TcpTransportOptions with a
 * `tls` field for the standard Node TLS knobs — `ca`, `cert`,
 * `key`, `rejectUnauthorized`, `servername`, etc. Pass a bundle
 * from `fs.readFileSync("/etc/holocron/ca.pem")` to pin a private
 * CA; set `servername` when dialing an IP but the server cert
 * carries a hostname SAN.
 *
 * For mTLS, set both `cert` + `key` to the client's PEM-encoded
 * material. The broker verifies against `--mqtt-tls-client-ca`
 * (or the equivalent native-wire flag).
 */
export interface TlsTransportOptions extends TcpTransportOptions {
  readonly tls?: tls.ConnectionOptions;
}

/**
 * Connect to a Holocron broker over TLS, run the handshake, and
 * return a ready-to-use `Transport`. The entire bytestream is
 * wrapped — the wire format inside the TLS tunnel is unchanged
 * from the plain-TCP transport.
 */
export async function connectTls(opts: TlsTransportOptions): Promise<Transport> {
  const sock = tls.connect({
    host: opts.host,
    port: opts.port,
    ...(opts.tls ?? {}),
  });
  sock.setNoDelay(true);
  const transport = new TcpTransport(sock);
  try {
    await transport.waitConnected(opts.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS);
    await transport.handshake(opts.credential);
  } catch (err) {
    sock.destroy();
    throw err;
  }
  return transport;
}

/**
 * Concrete `Transport` over a Node `net.Socket`. Handles:
 *
 * - Framing: buffers incoming bytes and emits whole frames as they
 *   complete (a single TCP read may deliver part of one frame or
 *   several complete frames back-to-back).
 * - Serialisation: callers hand off one request at a time; a
 *   request held while another is in flight is queued.
 * - Teardown: `close()` resolves after the socket is done, and any
 *   in-flight or queued request rejects.
 *
 * The frame-length ceiling is `MAX_FRAME_BYTES`; the broker sends
 * nothing larger, so a declared length above that is a protocol
 * violation and closes the connection.
 */
export class TcpTransport implements Transport {
  private buf = new Uint8Array(0);
  private readonly pending: Array<{
    req: Frame;
    resolve: (f: Frame) => void;
    reject: (e: unknown) => void;
  }> = [];
  private inFlight: { resolve: (f: Frame) => void; reject: (e: unknown) => void } | null = null;
  private closed = false;
  private readyErr: unknown = null;
  private readyPromise: Promise<void>;

  constructor(private readonly sock: net.Socket) {
    this.readyPromise = new Promise<void>((resolve, reject) => {
      sock.once("connect", () => {
        resolve();
      });
      sock.once("error", (err) => {
        this.readyErr = err;
        reject(err);
        this.failAll(err);
      });
    });
    sock.on("data", (chunk) => {
      this.onData(chunk);
    });
    sock.on("close", () => {
      if (!this.closed) {
        this.failAll(new ProtocolError("connection closed by remote"));
      }
    });
  }

  /** Wait for the socket's "connect" event or reject on timeout. */
  async waitConnected(timeoutMs: number): Promise<void> {
    if (this.readyErr !== null) {
      throw this.readyErr;
    }
    let timer: NodeJS.Timeout | null = null;
    const timeout = new Promise<void>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(new ProtocolError(`TCP connect timed out after ${timeoutMs}ms`));
      }, timeoutMs);
    });
    try {
      await Promise.race([this.readyPromise, timeout]);
    } finally {
      if (timer !== null) {
        clearTimeout(timer);
      }
    }
  }

  /**
   * Send a HandshakeRequest and verify the response. Must be called
   * exactly once, before any other request.
   */
  async handshake(credential?: { kind: CredentialKind; bytes: Uint8Array }): Promise<void> {
    const body = encodeHandshakeRequest({
      version: WIRE_VERSION,
      kind: credential?.kind ?? CredentialKind.None,
      credential: credential?.bytes ?? new Uint8Array(0),
    });
    const resp = await this.request({ op: OpCodes.Handshake, body });
    const hs = decodeHandshakeResponse(resp.body);
    if (hs.status !== Status.OK) {
      throw new ProtocolError(
        `handshake rejected: status=0x${hs.status.toString(16)} message=${JSON.stringify(hs.message)}`,
      );
    }
  }

  request(req: Frame): Promise<Frame> {
    if (this.closed) {
      return Promise.reject(new ProtocolError("transport closed"));
    }
    return new Promise<Frame>((resolve, reject) => {
      this.pending.push({ req, resolve, reject });
      this.pumpQueue();
    });
  }

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.failAll(new ProtocolError("transport closed"));
    await new Promise<void>((resolve) => {
      this.sock.end(() => {
        resolve();
      });
    });
  }

  // --------------------------------------------------------------------------
  // Internal
  // --------------------------------------------------------------------------

  private pumpQueue(): void {
    if (this.inFlight !== null) {
      return;
    }
    const next = this.pending.shift();
    if (next === undefined) {
      return;
    }
    this.inFlight = { resolve: next.resolve, reject: next.reject };
    this.sock.write(encodeFrame(next.req), (err) => {
      if (err && this.inFlight !== null) {
        const inflight = this.inFlight;
        this.inFlight = null;
        inflight.reject(err);
        this.pumpQueue();
      }
    });
  }

  private onData(chunk: Buffer): void {
    // Append to the rolling buffer, then peel off every whole
    // frame the buffer now contains. A single chunk may carry
    // part of a frame, a full frame, or several.
    const merged = new Uint8Array(this.buf.length + chunk.length);
    merged.set(this.buf, 0);
    merged.set(chunk, this.buf.length);
    this.buf = merged;

    for (;;) {
      let parsed: { frame: Frame; consumed: number } | null;
      try {
        parsed = decodeFrame(this.buf);
      } catch (err) {
        // Framing error — the socket is unusable; fail everything.
        this.failAll(err);
        this.sock.destroy();
        return;
      }
      if (parsed === null) {
        return;
      }
      if (parsed.consumed > MAX_FRAME_BYTES + 5) {
        // Defense in depth: decodeFrame already guards against
        // a declared body > MAX_FRAME_BYTES, so getting here
        // means something upstream handed us a larger frame.
        this.failAll(new ProtocolError("frame larger than MAX_FRAME_BYTES"));
        this.sock.destroy();
        return;
      }
      // Advance the buffer past the consumed frame.
      this.buf = this.buf.slice(parsed.consumed);
      this.deliver(parsed.frame);
    }
  }

  private deliver(frame: Frame): void {
    if (this.inFlight === null) {
      // Unsolicited frame — wire v1 has no server-push semantics,
      // so this is a protocol violation.
      this.failAll(new ProtocolError(`unsolicited frame opcode=0x${frame.op.toString(16)}`));
      this.sock.destroy();
      return;
    }
    const inflight = this.inFlight;
    this.inFlight = null;
    inflight.resolve(frame);
    this.pumpQueue();
  }

  private failAll(err: unknown): void {
    const wrapped = this.normalizeError(err);
    if (this.inFlight !== null) {
      const inflight = this.inFlight;
      this.inFlight = null;
      inflight.reject(wrapped);
    }
    const pending = this.pending.splice(0, this.pending.length);
    for (const p of pending) {
      p.reject(wrapped);
    }
  }

  /**
   * Wrap unknown errors (Node's `ECONNRESET`, generic Error, etc.)
   * into `ProtocolError` so callers always catch via the
   * `HolocronError` hierarchy. Already-wrapped errors pass through.
   */
  private normalizeError(err: unknown): unknown {
    if (err instanceof ProtocolError) {
      return err;
    }
    const message = err instanceof Error ? err.message : String(err);
    return new ProtocolError(`transport: ${message}`);
  }
}

/**
 * Re-export for callers who want to build a `Frame` with a known
 * opcode without importing it from `./wire.js` separately.
 */
export type { Frame, OpCode };
