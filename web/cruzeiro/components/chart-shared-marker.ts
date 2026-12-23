/** Receives the date read in another chart, or null when nobody reads it any more. */
type FollowDate = (date: string | null) => void;

/** Charts whose marker moves together. They share a date and never a place on the screen, because each chart has its own margins. */
export type SharedMarker = {
  /** Let a chart follow the others. The result ends it. */
  follow: (plot: HTMLElement, followDate: FollowDate) => () => void;
  /** Tell the other charts which date this one shows. */
  show: (plot: HTMLElement, date: string | null) => void;
};

/** Create one for each group of charts and give it to all of them. */
export function createSharedMarker(): SharedMarker {
  const followers = new Map<HTMLElement, FollowDate>();
  return {
    follow(plot, followDate) {
      followers.set(plot, followDate);
      return () => {
        // The chart may have been drawn again, and its newer drawing goes on following.
        if (followers.get(plot) === followDate) followers.delete(plot);
      };
    },
    show(plot, date) {
      followers.forEach((followDate, other) => {
        if (other !== plot) followDate(date);
      });
    },
  };
}

/** Move the marker of a drawing to a date read in another chart. It hides when this chart does not have the date. */
export function markerFollower(marker: SVGLineElement, dates: string[], xAt: (index: number) => number): FollowDate {
  return (date) => {
    const index = date === null ? -1 : dates.indexOf(date);
    marker.setAttribute("visibility", index < 0 ? "hidden" : "visible");
    if (index < 0) return;
    marker.setAttribute("x1", String(xAt(index)));
    marker.setAttribute("x2", String(xAt(index)));
  };
}
