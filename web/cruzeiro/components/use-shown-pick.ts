import { useState } from "react";

/**
 * The option that a list shows while the page loads what was picked in it, and how to pick one.
 * The pick shows at once, so that the arrow keys go on from it. When every navigation has ended, the page decides again.
 */
export function useShownPick(onScreen: string, isPending: boolean): [shown: string, pick: (value: string) => void] {
  const [picked, setPicked] = useState<string | null>(null);
  if (!isPending && picked !== null) setPicked(null);
  return [picked ?? onScreen, setPicked];
}
