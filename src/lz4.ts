/**
 * LZ4 block-format decoder — zero-dependency pure-TS implementation
 * sized against the broker's `codec=LZ4` FetchResponse payload.
 * Block format spec: https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md
 *
 * The decoder parses a sequence of "sequences":
 *
 *     [token][literal-len extra bytes?][literal bytes][offset u16-LE][match-len extra bytes?]
 *
 * `token` packs two 4-bit fields: high nibble = literal length token,
 * low nibble = match length token (match length = this + 4). A value
 * of 15 in either nibble signals "read 255-chain extension bytes
 * until you see a non-255". The last sequence in the block has
 * literals only — no offset / match — and the decoder detects it by
 * checking whether any input remains after the literal copy.
 *
 * Match copies MUST be byte-by-byte: a run-length pattern of
 * `offset=1, matchLen=N` depends on reading bytes written during
 * the match copy itself.
 */

/**
 * Inflate an LZ4-block-compressed buffer to its original bytes.
 *
 * @param src                The compressed block.
 * @param uncompressedLen    The size the decoded output must be. The
 *                           broker emits this as a u32 prefix on the
 *                           `codec=LZ4` FetchResponse layout —
 *                           pass it through here unchanged.
 * @throws Error on malformed input (out-of-bounds read, impossible
 *   match offset, size mismatch against `uncompressedLen`).
 */
export function decodeLz4Block(src: Uint8Array, uncompressedLen: number): Uint8Array {
  if (uncompressedLen === 0) {
    return new Uint8Array(0);
  }
  const dst = new Uint8Array(uncompressedLen);
  let srcPos = 0;
  let dstPos = 0;

  while (srcPos < src.length) {
    const token = src[srcPos++] ?? 0;
    let litLen = token >>> 4;
    if (litLen === 15) {
      for (;;) {
        if (srcPos >= src.length) {
          throw new Error("lz4: truncated literal-length extension");
        }
        const b = src[srcPos++] ?? 0;
        litLen += b;
        if (b !== 255) {
          break;
        }
      }
    }
    if (srcPos + litLen > src.length) {
      throw new Error("lz4: literal copy out of bounds");
    }
    if (dstPos + litLen > uncompressedLen) {
      throw new Error("lz4: literal copy overflows uncompressed length");
    }
    for (let i = 0; i < litLen; i++) {
      dst[dstPos++] = src[srcPos++] ?? 0;
    }
    if (srcPos >= src.length) {
      // Last sequence had literals only — valid end of block.
      break;
    }
    if (srcPos + 2 > src.length) {
      throw new Error("lz4: truncated match-offset");
    }
    const offset = (src[srcPos] ?? 0) | ((src[srcPos + 1] ?? 0) << 8);
    srcPos += 2;
    if (offset === 0) {
      throw new Error("lz4: zero match offset");
    }
    if (offset > dstPos) {
      throw new Error("lz4: match offset before start of output");
    }
    let matchLen = (token & 0x0f) + 4;
    if ((token & 0x0f) === 15) {
      for (;;) {
        if (srcPos >= src.length) {
          throw new Error("lz4: truncated match-length extension");
        }
        const b = src[srcPos++] ?? 0;
        matchLen += b;
        if (b !== 255) {
          break;
        }
      }
    }
    if (dstPos + matchLen > uncompressedLen) {
      throw new Error("lz4: match copy overflows uncompressed length");
    }
    const matchStart = dstPos - offset;
    // Byte-by-byte copy: offset may be smaller than matchLen for
    // run-length patterns, and the copy is defined to read bytes
    // written during the copy itself.
    for (let i = 0; i < matchLen; i++) {
      dst[dstPos++] = dst[matchStart + i] ?? 0;
    }
  }

  if (dstPos !== uncompressedLen) {
    throw new Error(`lz4: decoded ${dstPos} bytes, expected ${uncompressedLen}`);
  }
  return dst;
}
