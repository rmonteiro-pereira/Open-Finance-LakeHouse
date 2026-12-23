/** How a line is drawn: a colour token such as `--d-c1`, the dash pattern of an SVG stroke and its width. */
export type SwatchLine = { color: string; dash?: string; width?: number };

/** A short sample of a chart line, shown beside the name of what it draws. */
export function LineSwatch({ color, dash = "", width = 2.8 }: SwatchLine) {
  return (
    <svg width="22" height="10" aria-hidden="true" className="line-swatch">
      <line x1="0" x2="22" y1="5" y2="5" stroke={`var(${color})`} strokeWidth={width} strokeDasharray={dash} />
    </svg>
  );
}
