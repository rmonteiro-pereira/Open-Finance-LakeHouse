/** A decimal column encoded as exact scaled-integer differences, or the original column when it cannot be scaled exactly. */
export type PublishedColumn = (number | null)[] | string;

/** Choose only a decimal scale whose decoding reproduces every Number exactly. */
function decimalScale(values: (number | null)[]): number | undefined {
  for (let scale = 0; scale <= 6; scale++) {
    const factor = 10 ** scale;
    if (values.every((value) => value === null || (!Object.is(value, -0) && Number.isSafeInteger(Math.round(value * factor)) && Object.is(Math.round(value * factor) / factor, value)))) return scale;
  }
}

/** Null keeps its position and does not reset the previous published value. */
export function encodePublishedColumn(values: (number | null)[]): PublishedColumn {
  const scale = decimalScale(values);
  if (scale === undefined) return values;
  let previous = 0;
  const entries = values.map((value) => {
    if (value === null) return "";
    const integer = Math.round(value * 10 ** scale);
    const difference = integer - previous;
    previous = integer;
    return difference.toString(36);
  });
  if (entries.some((entry) => entry && !Number.isSafeInteger(parseInt(entry, 36)))) return values;
  const encoded = `${scale}:${entries.join(",")}`;
  return encoded.length < JSON.stringify(values).length ? encoded : values;
}

/** Restore the exact decimal Numbers rather than accumulating floating-point differences. */
export function decodePublishedColumn(column: PublishedColumn): (number | null)[] {
  if (typeof column !== "string") return column;
  const [scale, entries] = column.split(":");
  let previous = 0;
  return entries.split(",").map((entry) => {
    if (!entry) return null;
    previous += parseInt(entry, 36);
    return previous / 10 ** Number(scale);
  });
}
