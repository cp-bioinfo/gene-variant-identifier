/**
 * RFC 1952 + SAMv1 BGZF (Blocked GNU Zip Format) encoder.
 * Produces standard multi-member BGZF `.vcf.gz` archives with `BC` extra subfields
 * and the 28-byte EOF marker so exported files are directly indexable by `tabix`,
 * `bcftools index`, and `pysam.tabix_index`.
 */

import { deflateSync } from "fflate";

const BGZF_MAX_ISIZE = 65_280; // SAMv1 spec max uncompressed bytes per block
const BGZF_MAX_BLOCK_LEN = 65_536;
const BGZF_HEADER_AND_TRAILER = 18 + 8; // 10 gzip + 8 FEXTRA(BC) + 8 CRC32/ISIZE

const BGZF_EOF_BLOCK = new Uint8Array([
  0x1f, 0x8b, 0x08, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x06, 0x00, 0x42, 0x43,
  0x02, 0x00, 0x1b, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
]);

// Standard IEEE 802.3 CRC-32 lookup table
const CRC32_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) {
    c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  }
  CRC32_TABLE[i] = c >>> 0;
}

function crc32(data: Uint8Array): number {
  let crc = 0xffffffff;
  for (let i = 0; i < data.byteLength; i++) {
    crc = CRC32_TABLE[(crc ^ data[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function encodeBgzfBlock(slice: Uint8Array, deflated: Uint8Array): Uint8Array {
  const totalLen = BGZF_HEADER_AND_TRAILER + deflated.byteLength;
  if (totalLen > BGZF_MAX_BLOCK_LEN) {
    throw new Error(`BGZF block length (${totalLen}) exceeded 65536 bytes.`);
  }
  const bsize = totalLen - 1;
  const block = new Uint8Array(totalLen);
  // RFC 1952 gzip header with FEXTRA flag (0x04) and OS=255
  block[0] = 0x1f;
  block[1] = 0x8b;
  block[2] = 0x08;
  block[3] = 0x04;
  // MTIME (4..7) = 0, XFL (8) = 0
  block[9] = 0xff;
  // XLEN = 6
  block[10] = 0x06;
  block[11] = 0x00;
  // Subfield SI1='B'(66), SI2='C'(67), SLEN=2, BSIZE (little-endian uint16)
  block[12] = 0x42;
  block[13] = 0x43;
  block[14] = 0x02;
  block[15] = 0x00;
  block[16] = bsize & 0xff;
  block[17] = (bsize >>> 8) & 0xff;

  block.set(deflated, 18);

  const view = new DataView(block.buffer, block.byteOffset, block.byteLength);
  view.setUint32(18 + deflated.byteLength, crc32(slice), true);
  view.setUint32(22 + deflated.byteLength, slice.byteLength >>> 0, true);
  return block;
}

/**
 * Compress arbitrary bytes into a SAMv1-compliant multi-block BGZF stream with EOF marker.
 */
export function bgzfEncode(data: Uint8Array): Uint8Array {
  const blocks: Uint8Array[] = [];
  let totalBytes = 0;

  let offset = 0;
  while (offset < data.byteLength) {
    let chunkSize = Math.min(BGZF_MAX_ISIZE, data.byteLength - offset);
    let block: Uint8Array;
    // If incompressible random data ever expands past 65,536 total bytes, halve slice and retry.
    while (true) {
      const slice = data.subarray(offset, offset + chunkSize);
      const deflated = deflateSync(slice, { level: 6 });
      if (BGZF_HEADER_AND_TRAILER + deflated.byteLength <= BGZF_MAX_BLOCK_LEN) {
        block = encodeBgzfBlock(slice, deflated);
        break;
      }
      chunkSize = Math.floor(chunkSize / 2);
    }
    blocks.push(block);
    totalBytes += block.byteLength;
    offset += chunkSize;
  }

  blocks.push(BGZF_EOF_BLOCK);
  totalBytes += BGZF_EOF_BLOCK.byteLength;

  const out = new Uint8Array(totalBytes);
  let pos = 0;
  for (const b of blocks) {
    out.set(b, pos);
    pos += b.byteLength;
  }
  return out;
}
