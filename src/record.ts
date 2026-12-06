/**
 * Record types shared across producer and consumer. Mirrors the
 * broker's `proto.Record` shape and the Python SDK's `_record.py`.
 */

/**
 * A single key/value header attached to a record. Keys are UTF-8
 * strings; values are opaque bytes. Used for correlation IDs,
 * CloudEvents metadata, and idempotent-producer sequence stamps
 * (`HeaderProducerID` / `HeaderProducerSeq`).
 */
export interface Header {
  readonly key: string;
  readonly value: Uint8Array;
}

/**
 * A single produce or fetch record. Key, value, and headers are
 * all optional on the wire: a keyless tombstone has `key.length === 0`
 * and `value.length === 0`.
 *
 * - `key` — routing / compaction key. Null routes by round-robin;
 *   non-null hashes via FNV-1a 32-bit.
 * - `value` — the record payload. Opaque to the broker.
 * - `timestampMs` — producer-supplied Unix millisecond timestamp.
 *   Broker stamps its own if left `null`.
 * - `headers` — optional opaque metadata, preserved in order.
 */
export interface Record {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  readonly timestampMs: bigint | null;
  readonly headers: readonly Header[];
}

/**
 * Convenience constructor — fills in defaults for fields a caller
 * commonly omits. The producer accepts `Partial<Record>` via this
 * helper rather than exposing a class.
 */
export function makeRecord(
  init: {
    key?: Uint8Array | string | null;
    value?: Uint8Array | string | null;
    timestampMs?: bigint | number | null;
    headers?: readonly Header[];
  } = {},
): Record {
  return {
    key: toBytes(init.key),
    value: toBytes(init.value),
    timestampMs:
      init.timestampMs === null || init.timestampMs === undefined ? null : BigInt(init.timestampMs),
    headers: init.headers ?? [],
  };
}

function toBytes(v: Uint8Array | string | null | undefined): Uint8Array {
  if (v === null || v === undefined) {
    return EMPTY;
  }
  if (typeof v === "string") {
    return new TextEncoder().encode(v);
  }
  return v;
}

const EMPTY = new Uint8Array(0);

/**
 * Identifies one partition of one topic across the cluster.
 * Mirrors the Python SDK's `PartitionRef`.
 */
export interface PartitionRef {
  readonly topic: string;
  readonly partition: number;
}
