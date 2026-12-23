/** The three curves, in the order of their colours and columns. */
export const CURVE_NAMES = ["nominal", "real", "implied"] as const;
export type CurveName = (typeof CURVE_NAMES)[number];
export const CURVE_LABELS: Record<CurveName, string> = { nominal: "Prefixada", real: "Juro real", implied: "Inflação implícita" };

/** A bond or a contract on one trade date. */
export type CurveInstrument = {
  /** Follows the same bond or contract from day to day. Two bonds may mature on the same day, so a date never identifies one. */
  key: string;
  maturity: string;
  rate: number;
  /** The curve it was drawn on that day, or null when it was not drawn. */
  drawnOn: "nominal" | "real" | null;
  impliedInflation: number | null;
  /** The rate from the previous maturity that has one, or from the trade date, to this one. */
  forwardRate: number | null;
  hasCoupons: boolean;
};

/** The three rates at a fixed term, each null when no two quotes enclose it. */
export type CurveTerm = Record<CurveName, number | null> & { years: number; date: string };

/** Everything the page knows about one trade date. */
export type CurveDay = { day: string; instruments: CurveInstrument[]; terms: CurveTerm[] };

/** One point of a drawn curve. */
export type CurvePoint = Pick<CurveInstrument, "key" | "maturity" | "hasCoupons"> & { rate: number };
export type CurvePoints = Record<CurveName, CurvePoint[]>;

function rateOn(curve: CurveName, instrument: CurveInstrument | undefined): number | null {
  if (!instrument) return null;
  return curve === "implied" ? instrument.impliedInflation : instrument.rate;
}

function isDrawn(curve: CurveName, instrument: CurveInstrument): boolean {
  return curve === "implied" ? instrument.impliedInflation !== null : instrument.drawnOn === curve;
}

/**
 * The curves of a day. To compare, the bonds or contracts are those drawn on the chosen day, and `other` gives their rates on another one.
 * One without a rate on that day is left out, never replaced by another with the same maturity.
 */
export function curvePoints(chosen: CurveDay, other: CurveDay = chosen): CurvePoints {
  const otherByKey = new Map(other.instruments.map((instrument) => [instrument.key, instrument]));
  function drawnPoints(curve: CurveName): CurvePoint[] {
    return chosen.instruments
      .filter((instrument) => isDrawn(curve, instrument))
      .flatMap(({ key, maturity, hasCoupons }) => {
        const rate = rateOn(curve, otherByKey.get(key));
        return rate === null ? [] : [{ key, maturity, hasCoupons, rate }];
      })
      .sort((first, second) => first.maturity.localeCompare(second.maturity));
  }
  return { nominal: drawnPoints("nominal"), real: drawnPoints("real"), implied: drawnPoints("implied") };
}

/** One rate at a fixed term, or null when the day does not have it. */
export function termRate(day: CurveDay | undefined, years: number, curve: CurveName): number | null {
  return day?.terms.find((term) => term.years === years)?.[curve] ?? null;
}
