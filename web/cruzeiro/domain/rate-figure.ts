/** One of the headline figures of a rate page, in words. */
export type RateFigure = {
  name: string;
  value: string;
  /** How the number moved. Leave it out when the number has no value. */
  changes?: string;
  /** Smaller lines below the number: what it means, or why there is no value. */
  notes: string[];
};
