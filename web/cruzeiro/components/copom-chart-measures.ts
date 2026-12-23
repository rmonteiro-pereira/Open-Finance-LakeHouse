import type { SpacedDates } from "./chart-settings";
import { RATE_DATE_AXIS } from "./rate-chart-measures";

/** The charts by day of the Copom page name each month once. */
export const COPOM_DATE_AXIS: SpacedDates = { ...RATE_DATE_AXIS, monthly: true };
