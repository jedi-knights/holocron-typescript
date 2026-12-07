/**
 * LZ4 block-format decoder unit tests. The byte-for-byte compat
 * check against the Go reference lives in `wire.test.ts` under the
 * `FetchResponse_LZ4 conformance` block; these tests cover the
 * literals-only edge case plus malformed inputs that a valid block
 * can never produce.
 */

import { describe, expect, it } from "vitest";
import { decodeLz4Block } from "../src/lz4.js";

describe("decodeLz4Block", () => {
  it("returns an empty buffer when uncompressedLen is 0", () => {
    const got = decodeLz4Block(new Uint8Array(0), 0);
    expect(got).toHaveLength(0);
  });

  it("decodes a single literals-only sequence (no match)", () => {
    // Token 0xB0 = 11 literal bytes, match token irrelevant since the
    // block ends right after the literal copy (last-sequence form).
    const src = new Uint8Array([
      0xb0, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x20, 0x77, 0x6f, 0x72, 0x6c, 0x64,
    ]);
    const got = decodeLz4Block(src, 11);
    expect(new TextDecoder().decode(got)).toBe("hello world");
  });

  it("decodes a 15+ literal-length chain extension", () => {
    // litLen = 15 + 5 = 20 bytes ("abcdeabcdeabcdeabcde"). Token high
    // nibble = 0xF triggers the 255-chain, next byte 5 completes it.
    const text = "abcdeabcdeabcdeabcde";
    const body = new TextEncoder().encode(text);
    const src = new Uint8Array(1 + 1 + body.length);
    src[0] = 0xf0; // litLen token = 15
    src[1] = 5; // extension = 5, total litLen = 20
    src.set(body, 2);
    const got = decodeLz4Block(src, text.length);
    expect(new TextDecoder().decode(got)).toBe(text);
  });

  it("rejects a decoded size mismatch", () => {
    // Says 11 literals, caller asks for 10 uncompressed bytes.
    const src = new Uint8Array([0xb0, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107]);
    expect(() => decodeLz4Block(src, 10)).toThrow(/overflows uncompressed length/);
  });

  it("rejects a match offset that points before the start of output", () => {
    // 2 literals then match offset = 5 (> dstPos=2). Any valid LZ4
    // block has `offset <= dstPos`, so this is purely malformed input.
    const src = new Uint8Array([0x20, 97, 98, 0x05, 0x00]);
    expect(() => decodeLz4Block(src, 10)).toThrow(/match offset before start of output/);
  });
});
