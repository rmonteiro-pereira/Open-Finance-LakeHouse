/** The size of a drawing in its own units, and whether the page always shows it at that size. */
type DrawingScale = { width: number; keepsScale?: boolean };

/** Where a pointer is in the units of a drawing. `scale` says how many of them one pixel of the page is: a drawing without a scale of its own to keep shrinks with its plot. */
export function pointInDrawing(svg: SVGSVGElement, { clientX, clientY }: Pick<MouseEvent, "clientX" | "clientY">, { width, keepsScale }: DrawingScale) {
  const box = svg.getBoundingClientRect();
  const scale = keepsScale ? 1 : width / box.width;
  return { x: (clientX - box.left) * scale, y: (clientY - box.top) * scale, scale };
}
