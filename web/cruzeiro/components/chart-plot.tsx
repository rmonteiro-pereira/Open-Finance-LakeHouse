"use client";

import { useEffect, useLayoutEffect, useRef, useState, type HTMLAttributes } from "react";

type Paint = () => void;
type Draw = (element: HTMLDivElement) => Paint | void;
type Load = () => Promise<Draw>;

const pendingPaints = new Set<Paint>();
let frame: number | null = null;

function schedulePaint(paint: Paint) {
  pendingPaints.add(paint);
  if (frame === null) frame = window.setTimeout(paintNext, 0);
}

function paintNext() {
  frame = null;
  const paint = pendingPaints.values().next().value;
  if (!paint) return;
  pendingPaints.delete(paint);
  // Separate tasks let input run between charts instead of inside one animation frame.
  if (pendingPaints.size) frame = window.setTimeout(paintNext, 0);
  paint();
}

/** A drawing taller than its new box would hold the box open. Out of the flow it keeps its place on the screen, and the box has its new height at once. */
function takeOutOfFlow(plot: HTMLElement) {
  for (const drawing of plot.children) (drawing as HTMLElement | SVGElement).style.position = "absolute";
}

/**
 * Start charts near the viewport and skip the copy hidden by responsive CSS.
 * `reservedHeights` names the heights that the page keeps for the chart. When they change, the cards around it move in the same frame,
 * so a chart that is already on the page is drawn again without waiting for its turn. After a choice on the page, as another day, type or bond,
 * that is before the browser paints. After a new window size or a late font the old drawing may show for a frame, over a box that has its new height.
 */
export function useVisiblePlot(load: Load, redrawOnResize = true, reservedHeights = "") {
  const plot = useRef<HTMLDivElement>(null);
  const drawnHeights = useRef<string | null>(null);
  const isOutdated = useRef(false);
  // This runs before the cards measure each other, because the effects of a chart come before those of the cards that hold it.
  useLayoutEffect(() => {
    if (!plot.current || drawnHeights.current === null || drawnHeights.current === reservedHeights) return;
    takeOutOfFlow(plot.current);
    isOutdated.current = true;
  }, [reservedHeights]);
  useEffect(() => {
    if (!plot.current) return;
    const element = plot.current;
    let active = true;
    let draw: Draw | undefined;
    let dispose: Paint | void;
    let drawnWidth = 0;
    function paint() {
      const width = element.clientWidth;
      if (width === 0) {
        dispose?.();
        dispose = undefined;
        drawnWidth = 0;
        drawnHeights.current = null;
        return;
      }
      if (!draw || width === drawnWidth) return;
      dispose?.();
      dispose = draw(element);
      drawnWidth = width;
      drawnHeights.current = reservedHeights;
      isOutdated.current = false;
    }
    const resize = new ResizeObserver(() => {
      if (redrawOnResize || !element.clientWidth || !drawnWidth) schedulePaint(paint);
    });
    /** The renderer is in memory after the first drawing, so the second one does not wait for a download. */
    async function start(run: (paint: Paint) => void) {
      const loaded = await load();
      if (!active) return;
      draw = loaded;
      resize.observe(element);
      run(paint);
    }
    const visibility = new IntersectionObserver(
      ([entry]) => {
        if (!entry.isIntersecting || !entry.intersectionRect.width) return;
        visibility.disconnect();
        void start(schedulePaint);
      },
      { rootMargin: "160px 0px" },
    );
    if (isOutdated.current) void start((paintNow) => paintNow());
    else visibility.observe(element);
    return () => {
      active = false;
      visibility.disconnect();
      resize.disconnect();
      pendingPaints.delete(paint);
      dispose?.();
    };
  }, [load, redrawOnResize, reservedHeights]);
  return plot;
}

/** The server emits the plot box, with a first drawing when the page has one, while the browser loads the renderer. */
export function ChartPlot({ load, firstDrawing, ...attributes }: HTMLAttributes<HTMLDivElement> & { load: Load; firstDrawing?: string }) {
  const plot = useVisiblePlot(load, true, JSON.stringify(attributes.style ?? null));
  // Only the markup of the first render is used. A later one would cover the browser's drawing until the renderer runs again.
  // It comes from our own drawing code, which escapes every label.
  const [content] = useState(firstDrawing ? { __html: firstDrawing } : undefined);
  return <div {...attributes} ref={plot} dangerouslySetInnerHTML={content} />;
}
