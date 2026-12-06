/**
 * CRC32C (Castagnoli) correctness tests.
 *
 * Pinned against the published reference vectors used by RFC 3720
 * (iSCSI) and matched byte-for-byte by Go's stdlib
 * `crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))`. If
 * the TypeScript implementation ever drifts, every framed-record
 * decoder downstream would reject the broker's responses.
 */

import { describe, expect, it } from "vitest";
import { crc32c } from "../src/crc32c.js";

describe("crc32c — reference vectors", () => {
  // Reference values from the Castagnoli test corpus; verified
  // against Go's crc32.Checksum with crc32.Castagnoli.
  const cases: ReadonlyArray<{ input: string; want: number }> = [
    { input: "", want: 0x00000000 },
    { input: "a", want: 0xc1d04330 },
    { input: "abc", want: 0x364b3fb7 },
    { input: "123456789", want: 0xe3069283 },
    { input: "The quick brown fox jumps over the lazy dog", want: 0x22620404 },
  ];

  for (const c of cases) {
    it(`${JSON.stringify(c.input)} → 0x${c.want.toString(16)}`, () => {
      const got = crc32c(new TextEncoder().encode(c.input));
      expect(got.toString(16)).toBe(c.want.toString(16));
    });
  }
});
