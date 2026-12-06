/**
 * CRC32C (Castagnoli) checksum.
 *
 * Software implementation using the Sarwate lookup-table algorithm.
 * Matches the Go stdlib `hash/crc32` with the Castagnoli polynomial
 * (0x1EDC6F41, reflected form 0x82F63B78) byte-for-byte — the Go
 * broker uses this same CRC on every record frame, so a TypeScript
 * decoder that re-computes CRC and compares against the stored
 * trailer will reject any wire corruption the Go broker would also
 * reject.
 *
 * The table is generated lazily on first use (~256 u32 values,
 * ~1 KB). Subsequent calls reuse it.
 *
 * Reference: https://en.wikipedia.org/wiki/Cyclic_redundancy_check
 * and the Go stdlib `src/hash/crc32/crc32.go`.
 */

const CASTAGNOLI_POLY = 0x82f63b78;

let table: Uint32Array | null = null;

function ensureTable(): Uint32Array {
  if (table !== null) {
    return table;
  }
  const t = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let crc = i >>> 0;
    for (let j = 0; j < 8; j++) {
      // Branchless reflected-form step.
      crc = (crc >>> 1) ^ ((crc & 1) !== 0 ? CASTAGNOLI_POLY : 0);
    }
    t[i] = crc >>> 0;
  }
  table = t;
  return t;
}

/**
 * CRC32C (Castagnoli) over `bytes`. Returns an unsigned 32-bit
 * integer. The checksum is initialised with all-ones and finalised
 * by xor-ing with all-ones, matching Go's `crc32.Checksum(data,
 * crc32.MakeTable(crc32.Castagnoli))`.
 */
export function crc32c(bytes: Uint8Array): number {
  const t = ensureTable();
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    const byte = bytes[i] ?? 0;
    crc = (t[(crc ^ byte) & 0xff] ?? 0) ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}
