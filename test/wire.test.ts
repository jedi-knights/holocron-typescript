/**
 * Byte-for-byte conformance against the main repo's wire v1
 * fixture file. Every encoder/decoder pair is pinned to the Go
 * reference output in `test/fixtures/wire-v1-fixtures.json`; any
 * drift in either direction surfaces here before shipping.
 *
 * The fixture file is produced by the Go wire-capture script
 * (`go run ./scripts/wire-capture --format=json` in the main
 * repo) and refreshed by `npm run fixtures:refresh`.
 *
 * This slice ships only the HandshakeRequest conformance test.
 * ProduceRequest / FetchRequest / etc. land in follow-ups as
 * their encoders are implemented.
 */

import { describe, expect, it } from "vitest";
import {
  type CredentialKind,
  WIRE_VERSION,
  decodeHandshakeRequest,
  encodeHandshakeRequest,
} from "../src/wire.js";
import fixtures from "./fixtures/wire-v1-fixtures.json" with { type: "json" };

interface Fixture {
  readonly name: string;
  readonly about: string;
  readonly struct: Record<string, unknown>;
  readonly hex: string;
}

interface FixtureFile {
  readonly stable_api_version: number;
  readonly wire_version: number;
  readonly entries: readonly Fixture[];
}

const fx = fixtures as FixtureFile;

/** Decode a hex string (no "0x" prefix, no separators) to bytes. */
function fromHex(h: string): Uint8Array {
  if (h.length % 2 !== 0) {
    throw new Error(`hex length ${h.length} is not even`);
  }
  const out = new Uint8Array(h.length / 2);
  for (let i = 0; i < out.length; i++) {
    const hi = Number.parseInt(h.slice(i * 2, i * 2 + 1), 16);
    const lo = Number.parseInt(h.slice(i * 2 + 1, i * 2 + 2), 16);
    if (Number.isNaN(hi) || Number.isNaN(lo)) {
      throw new Error(`invalid hex at offset ${i * 2}: ${h.slice(i * 2, i * 2 + 2)}`);
    }
    out[i] = (hi << 4) | lo;
  }
  return out;
}

function toHex(b: Uint8Array): string {
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

function requireFixture(name: string): Fixture {
  const found = fx.entries.find((e) => e.name === name);
  if (!found) {
    throw new Error(`fixture ${name} not found`);
  }
  return found;
}

describe("fixture file sanity", () => {
  it("has entries", () => {
    expect(fx.entries.length).toBeGreaterThan(0);
  });

  it("advertises a wire_version the SDK understands", () => {
    // The SDK's WIRE_VERSION tracks the fixture file's version.
    // If this fails, refresh the fixtures and bump WIRE_VERSION.
    expect(fx.wire_version).toBe(WIRE_VERSION);
  });
});

describe("HandshakeRequest conformance", () => {
  const fixture = requireFixture("HandshakeRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const credential = base64Decode(fixture.struct.Credential_b64 as string);
    const got = encodeHandshakeRequest({
      version: fixture.struct.Version as number,
      kind: fixture.struct.CredentialKind as CredentialKind,
      credential,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHandshakeRequest(wantBytes);
    expect(decoded.version).toBe(fixture.struct.Version);
    expect(decoded.kind).toBe(fixture.struct.CredentialKind);
    expect(toHex(decoded.credential)).toBe(
      toHex(base64Decode(fixture.struct.Credential_b64 as string)),
    );
  });
});

function base64Decode(b64: string): Uint8Array {
  // Node 20 has atob in the global scope; use it for small payloads
  // without pulling Buffer into the public surface.
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}
