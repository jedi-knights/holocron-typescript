/**
 * Idempotent-producer helpers.
 *
 * MQTT, Kafka, and Holocron all suffer the same classic
 * "producer retried a write after a timeout but the broker
 * already applied the first attempt" failure mode. Holocron
 * side-steps it via broker-side deduplication keyed on two
 * record headers the client stamps:
 *
 *   holocron.producer.id   — 32-char hex (16 random bytes)
 *   holocron.producer.seq  — 8-byte big-endian u64, monotonic
 *                            per (producer, partition) pair
 *
 * The broker remembers the last sequence it saw per
 * (producer, partition) pair and drops duplicates whose seq
 * matches or is below that mark. The SDK's job is to assign
 * sequences monotonically; the broker does everything else.
 *
 * This module is byte-level and pure — the Client wires it in.
 */

import { randomBytes } from "node:crypto";
import type { Header } from "./record.js";

/** Record header key for the producer identity. */
export const HeaderProducerID = "holocron.producer.id";

/** Record header key for the per-partition monotonic sequence. */
export const HeaderProducerSeq = "holocron.producer.seq";

/**
 * Generate a fresh 128-bit random producer ID, hex-encoded.
 * Matches the Go SDK's `newProducerID` byte-for-byte: 16
 * random bytes rendered as 32 lowercase hex chars.
 */
export function newProducerID(): string {
  return randomBytes(16).toString("hex");
}

/**
 * Encode `seq` as an 8-byte big-endian value — the exact wire
 * shape the broker expects in `HeaderProducerSeq`.
 */
export function encodeSeq(seq: bigint): Uint8Array {
  const out = new Uint8Array(8);
  const view = new DataView(out.buffer);
  view.setBigUint64(0, seq, false);
  return out;
}

/**
 * Append the two idempotency headers to a header list without
 * mutating the input. Order matches the Go SDK: producer id first,
 * then sequence, both after any user-supplied headers.
 */
export function stampIdempotencyHeaders(
  headers: readonly Header[],
  producerID: string,
  seq: bigint,
): Header[] {
  return [
    ...headers,
    { key: HeaderProducerID, value: new TextEncoder().encode(producerID) },
    { key: HeaderProducerSeq, value: encodeSeq(seq) },
  ];
}
