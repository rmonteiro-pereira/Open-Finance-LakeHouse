/** Distance in pixels from the last-price tag's centre within which a tick label would be covered by the tag (its half height plus the label's). */
export const TAG_CLEARANCE_PIXELS = 18;

/**
 * Price-axis labels with the ones under the last-price tag left empty, so every drawn label is whole.
 * `toY` converts a price to a pixel row, and gives null while the axis has no layout yet; then every label is kept.
 */
export function axisLabels(prices: readonly number[], lastClose: number, toY: (price: number) => number | null, format: (price: number) => string): string[] {
  const tagY = toY(lastClose);
  return prices.map((price) => {
    const y = toY(price);
    const covered = tagY !== null && y !== null && Math.abs(y - tagY) < TAG_CLEARANCE_PIXELS;
    return covered ? "" : format(price);
  });
}
