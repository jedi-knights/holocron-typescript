/**
 * Partitioner correctness tests.
 *
 * `fnv1a32` is pinned against the published FNV-1a reference
 * vectors (http://www.isthe.com/chongo/tech/comp/fnv/) so the
 * TypeScript implementation stays byte-for-byte compatible with
 * the Go `hash/fnv` package. The Go SDK uses `hash/fnv.New32a()`,
 * which produces identical output for the same input bytes.
 *
 * `DefaultPartitioner` is tested for the three behaviours the
 * contract promises: same key → same partition, keyless keys
 * spread via round-robin, and partition indices stay in range.
 */

import { describe, expect, it } from "vitest";
import { DefaultPartitioner, fnv1a32 } from "../src/partitioner.js";

describe("fnv1a32 — published reference vectors", () => {
  // Reference values from the FNV-1a authoritative test vectors
  // (http://www.isthe.com/chongo/tech/comp/fnv/test_fnv.c, column for
  // Fnv32a). These are the same values Go's hash/fnv package returns.
  const cases: ReadonlyArray<{ input: string; want: number }> = [
    { input: "", want: 0x811c9dc5 },
    { input: "a", want: 0xe40c292c },
    { input: "foobar", want: 0xbf9cf968 },
  ];

  for (const c of cases) {
    it(`${JSON.stringify(c.input)} → 0x${c.want.toString(16)}`, () => {
      const got = fnv1a32(new TextEncoder().encode(c.input));
      expect(got.toString(16)).toBe(c.want.toString(16));
    });
  }
});

describe("DefaultPartitioner", () => {
  it("routes the same key to the same partition every time", () => {
    const p = new DefaultPartitioner();
    const key = new TextEncoder().encode("user-42");
    const first = p.partition(key, 8);
    for (let i = 0; i < 20; i++) {
      expect(p.partition(key, 8)).toBe(first);
    }
  });

  it("different keys land across partitions (sanity sweep)", () => {
    const p = new DefaultPartitioner();
    const seen = new Set<number>();
    for (let i = 0; i < 64; i++) {
      seen.add(p.partition(new TextEncoder().encode(`user-${i}`), 8));
    }
    // With 64 distinct keys and 8 partitions, FNV-1a is uniform
    // enough that every partition should land at least once.
    expect(seen.size).toBe(8);
  });

  it("keyless records round-robin across partitions", () => {
    const p = new DefaultPartitioner();
    const empty = new Uint8Array(0);
    const first10: number[] = [];
    for (let i = 0; i < 10; i++) {
      first10.push(p.partition(empty, 4));
    }
    expect(first10).toEqual([0, 1, 2, 3, 0, 1, 2, 3, 0, 1]);
  });

  it("every returned index is in [0, partitionCount)", () => {
    const p = new DefaultPartitioner();
    for (let i = 0; i < 128; i++) {
      const idx = p.partition(new TextEncoder().encode(`k${i}`), 7);
      expect(idx).toBeGreaterThanOrEqual(0);
      expect(idx).toBeLessThan(7);
    }
  });

  it("throws on non-positive partitionCount", () => {
    const p = new DefaultPartitioner();
    expect(() => p.partition(new Uint8Array([1]), 0)).toThrow();
    expect(() => p.partition(new Uint8Array([1]), -1)).toThrow();
  });
});
