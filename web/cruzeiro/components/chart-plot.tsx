"use client";

import { useEffect, useRef, useState, type HTMLAttributes } from "react";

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

/** Start charts near the viewport and skip the copy hidden by responsive CSS. */
export function useVisiblePlot(load: Load, redrawOnResize = true) {
  const plot = useRef<HTMLDivElement>(null);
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
        return;
      }
      if (!draw || width === drawnWidth) return;
      dispose?.();
      dispose = draw(element);
      drawnWidth = width;
    }
    const resize = new ResizeObserver(() => {
      if (redrawOnResize || !element.clientWidth || !drawnWidth) schedulePaint(paint);
    });
    const visibility = new IntersectionObserver(
      ([entry]) => {
        if (!entry.isIntersecting || !entry.intersectionRect.width) return;
        visibility.disconnect();
        void load().then((loaded) => {
          if (!active) return;
          draw = loaded;
          resize.observe(element);
          schedulePaint(paint);
        });
      },
      { rootMargin: "160px 0px" },
    );
    visibility.observe(element);
    return () => {
      active = false;
      visibility.disconnect();
      resize.disconnect();
      pendingPaints.delete(paint);
      dispose?.();
    };
  }, [load, redrawOnResize]);
  return plot;
}

/** The server emits the plot box, with a first drawing when the page has one, while the browser loads the renderer. */
export function ChartPlot({ load, firstDrawing, ...attributes }: HTMLAttributes<HTMLDivElement> & { load: Load; firstDrawing?: string }) {
  const plot = useVisiblePlot(load);
  // Only the markup of the first render is used. A later one would cover the browser's drawing until the renderer runs again.
  // It comes from our own drawing code, which escapes every label.
  const [content] = useState(firstDrawing ? { __html: firstDrawing } : undefined);
  return <div {...attributes} ref={plot} dangerouslySetInnerHTML={content} />;
}
