/**
 * Partitioner — picks the partition index a record lands on.
 *
 * The default partitioner is **FNV-1a 32-bit over the record key**,
 * matching the Go SDK byte-for-byte so a TypeScript producer and
 * a Go producer sending the same key hit the same partition. For
 * keyless records, an atomic round-robin counter spreads the load
 * evenly across the configured partition count.
 *
 * The `Partitioner` interface is a `Protocol`-style structural type:
 * any object with a `.partition(key, count)` method qualifies.
 * Callers that need custom routing (hash by prefix, stick to one
 * partition for a tenant, etc.) can implement it without pulling
 * this module.
 */

/**
 * Pick the partition index for a record.
 *
 * - `key` is the record's key bytes. Length 0 means "no key" — the
 *   implementation should route via some keyless strategy (default:
 *   round-robin).
 * - `partitionCount` is the number of partitions on the topic; the
 *   return value must be in `[0, partitionCount)`.
 */
export interface Partitioner {
  partition(key: Uint8Array, partitionCount: number): number;
}

/**
 * FNV-1a 32-bit over the key bytes modulo partitionCount. For a
 * zero-length key, returns the next round-robin index. Thread-safe
 * on Node (no shared mutable state across workers; the counter is
 * per-instance).
 *
 * Reference: http://www.isthe.com/chongo/tech/comp/fnv/#FNV-1a
 * The constants (offset basis 0x811c9dc5, prime 0x01000193) match
 * the Go `hash/fnv` package exactly.
 */
export class DefaultPartitioner implements Partitioner {
  private rrCounter = 0;

  partition(key: Uint8Array, partitionCount: number): number {
    if (partitionCount <= 0) {
      throw new Error(`partitionCount must be positive, got ${partitionCount}`);
    }
    if (key.length === 0) {
      const idx = this.rrCounter % partitionCount;
      this.rrCounter = (this.rrCounter + 1) >>> 0;
      return idx;
    }
    return fnv1a32(key) % partitionCount;
  }
}

/**
 * FNV-1a 32-bit over `bytes`. Exposed so tests and callers that
 * want the raw hash (e.g. to derive a composite key) can reuse it
 * without allocating a `DefaultPartitioner` instance.
 *
 * Implementation note: JavaScript's `*` on 32-bit integers overflows
 * into floats. We use `Math.imul` for the multiply (returns a
 * 32-bit integer) and `>>> 0` to re-cast after xor so the final
 * result stays an unsigned 32-bit value.
 */
export function fnv1a32(bytes: Uint8Array): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < bytes.length; i++) {
    const byte = bytes[i] ?? 0;
    hash ^= byte;
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}
