/**
 * Idempotency header stamping — unit level.
 *
 * Client-level end-to-end verification (headers actually reach the
 * broker on a publish, sequence advances per partition) lives in
 * `client.test.ts` under the "idempotent publish" block.
 */

import { describe, expect, it } from "vitest";
import {
  HeaderProducerID,
  HeaderProducerSeq,
  encodeSeq,
  newProducerID,
  stampIdempotencyHeaders,
} from "../src/idempotency.js";

describe("newProducerID", () => {
  it("returns 32 lowercase hex chars (128 bits)", () => {
    const id = newProducerID();
    expect(id).toMatch(/^[0-9a-f]{32}$/);
  });

  it("differs between calls (cryptographic RNG, not a counter)", () => {
    const seen = new Set<string>();
    for (let i = 0; i < 100; i++) {
      seen.add(newProducerID());
    }
    expect(seen.size).toBe(100);
  });
});

describe("encodeSeq", () => {
  it("encodes 0n as 8 zero bytes", () => {
    const bytes = encodeSeq(0n);
    expect(Array.from(bytes)).toEqual([0, 0, 0, 0, 0, 0, 0, 0]);
  });

  it("encodes 1n as big-endian u64", () => {
    const bytes = encodeSeq(1n);
    expect(Array.from(bytes)).toEqual([0, 0, 0, 0, 0, 0, 0, 1]);
  });

  it("encodes a large value byte-for-byte", () => {
    const bytes = encodeSeq(0x0123_4567_89ab_cdefn);
    expect(Array.from(bytes)).toEqual([0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]);
  });
});

describe("stampIdempotencyHeaders", () => {
  it("appends id + seq headers in that order after user headers", () => {
    const user = [{ key: "trace", value: new TextEncoder().encode("abc") }];
    const stamped = stampIdempotencyHeaders(user, "deadbeef", 42n);
    expect(stamped).toHaveLength(3);
    expect(stamped[0]?.key).toBe("trace");
    expect(stamped[1]?.key).toBe(HeaderProducerID);
    expect(new TextDecoder().decode(stamped[1]?.value)).toBe("deadbeef");
    expect(stamped[2]?.key).toBe(HeaderProducerSeq);
    expect(Array.from(stamped[2]?.value ?? new Uint8Array())).toEqual([0, 0, 0, 0, 0, 0, 0, 42]);
  });

  it("does not mutate the input array", () => {
    const user = [{ key: "k", value: new Uint8Array([1]) }];
    stampIdempotencyHeaders(user, "x", 0n);
    expect(user).toHaveLength(1);
  });
});
