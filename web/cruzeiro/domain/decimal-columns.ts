/** A decimal column encoded as exact scaled-integer differences, or the original column when it cannot be scaled exactly. */
export type DecimalColumn = (number | null)[] | string;

/** Choose only a decimal scale whose decoding reproduces every Number exactly. */
function decimalScale(values: (number | null)[]): number | undefined {
  for (let scale = 0; scale <= 8; scale++) {
    const factor = 10 ** scale;
    if (values.every((value) => value === null || (!Object.is(value, -0) && Number.isSafeInteger(Math.round(value * factor)) && Object.is(Math.round(value * factor) / factor, value)))) return scale;
  }
}

/** Null keeps its position and does not reset the previous published value. */
export function encodeDecimalColumn(values: (number | null)[]): DecimalColumn {
  const scale = decimalScale(values);
  if (scale === undefined) return values;
  let previous = 0;
  const differences = values.map((value) => {
    if (value === null) return null;
    const integer = Math.round(value * 10 ** scale);
    const difference = integer - previous;
    previous = integer;
    return difference;
  });
  if (differences.some((difference) => difference !== null && !Number.isSafeInteger(difference))) return values;
  const present = differences.filter((difference) => difference !== null);
  // The first value keeps the shared decimal offset; later differences share an exact integer unit.
  const divisor = present.slice(1).reduce(greatestCommonDivisor, 0) || 1;
  let isFirst = true;
  const entries = differences.map((difference) => {
    if (difference === null) return "";
    const integer = isFirst ? difference : difference / divisor;
    isFirst = false;
    return integer.toString(36);
  });
  const header = divisor > 1 ? `${scale}/${divisor}` : String(scale);
  const encoded = `${header}:${entries.join(",")}`;
  return encoded.length < JSON.stringify(values).length ? encoded : values;
}

/** Restore the exact decimal Numbers rather than accumulating floating-point differences. */
export function decodeDecimalColumn(column: DecimalColumn): (number | null)[] {
  if (typeof column !== "string") return column;
  const [header, entries] = column.split(":");
  const [scale, divisor = "1"] = header.split("/");
  let previous = 0;
  let isFirst = true;
  return entries.split(",").map((entry) => {
    if (!entry) return null;
    previous += parseInt(entry, 36) * (isFirst ? 1 : Number(divisor));
    isFirst = false;
    return previous / 10 ** Number(scale);
  });
}

/** Find the integer unit shared by successive exact differences. */
function greatestCommonDivisor(first: number, second: number): number {
  let left = Math.abs(first);
  let right = Math.abs(second);
  while (right) {
    const remainder = left % right;
    left = right;
    right = remainder;
  }
  return left;
}
