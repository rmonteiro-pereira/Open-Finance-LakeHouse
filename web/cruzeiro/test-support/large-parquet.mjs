// The site keeps a small table whole and reads a large one in ranges. This makes a small test table count as a large one.
const PADDING_BYTES = 2_000_000;
/** The last eight bytes of a Parquet file are the length of its footer and the closing mark. */
const TRAILER_BYTES = 8;

/** The same table with unused bytes before its footer. The row groups stay in their places, so every offset in the footer still holds. */
export function largeParquet(file) {
  const footerStart = file.length - TRAILER_BYTES - file.readUInt32LE(file.length - TRAILER_BYTES);
  return Buffer.concat([file.subarray(0, footerStart), Buffer.alloc(PADDING_BYTES), file.subarray(footerStart)]);
}
