import { shiftDays } from "./numbers";

/** Where the curves come from, in the order of their buttons. */
export const CURVE_SOURCES = ["di", "tesouro"] as const;
export type CurveSource = (typeof CURVE_SOURCES)[number];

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
  /** Contracts traded that day. Null for a bond. */
  contracts: number | null;
};

/** The three rates at a fixed term, each null when no two quotes enclose it. */
export type CurveTerm = Record<CurveName, number | null> & { years: number; date: string };

/** Everything the page knows about one trade date. */
export type CurveDay = { day: string; instruments: CurveInstrument[]; terms: CurveTerm[] };

/** One point of a drawn curve. */
export type CurvePoint = Pick<CurveInstrument, "key" | "maturity" | "hasCoupons" | "contracts"> & { rate: number };
export type CurvePoints = Record<CurveName, CurvePoint[]>;

/** What makes a contract of real interest (DAP) part of the drawn curve, as CURVE_RULES in ofl/interest_rate_curve.py decides it for each day. */
export const REAL_CONTRACT_RULE = { minimumContracts: 1000, minimumDays: 365 };

function isRealContract({ key, contracts }: CurveInstrument): boolean {
  return contracts !== null && key.startsWith("DAP");
}

/** Some files of B3 come without any contract of real interest. The fixed rates of that day are still good. */
export function lacksRealContracts({ instruments }: CurveDay): boolean {
  return instruments.some(({ contracts }) => contracts !== null) && !instruments.some(isRealContract);
}

function rateOn(curve: CurveName, instrument: CurveInstrument | undefined): number | null {
  if (!instrument) return null;
  return curve === "implied" ? instrument.impliedInflation : instrument.rate;
}

/** The implied inflation is drawn at every bond that has it, but among the contracts only at those of the real curve. */
function isDrawn(curve: CurveName, instrument: CurveInstrument): boolean {
  if (curve !== "implied") return instrument.drawnOn === curve;
  return instrument.impliedInflation !== null && (instrument.contracts === null || instrument.drawnOn === "real");
}

/**
 * The contracts of real interest to compare when the chosen day has none: those that traded enough on the other day and
 * are still long enough counted from the chosen one.
 */
function realContractsFor(chosen: CurveDay, other: CurveDay): CurveInstrument[] {
  const shortest = shiftDays(chosen.day, REAL_CONTRACT_RULE.minimumDays);
  return other.instruments.filter((contract) => isRealContract(contract) && contract.contracts! >= REAL_CONTRACT_RULE.minimumContracts && contract.maturity >= shortest);
}

/**
 * The curves of a day. To compare, the bonds or contracts are those drawn on the chosen day, and `other` gives their rates on another one.
 * One without a rate on that day is left out, never replaced by another with the same maturity.
 */
export function curvePoints(chosen: CurveDay, other: CurveDay = chosen): CurvePoints {
  const otherByKey = new Map(other.instruments.map((instrument) => [instrument.key, instrument]));
  const borrowed = lacksRealContracts(chosen) ? realContractsFor(chosen, other) : [];
  function drawnPoints(curve: CurveName): CurvePoint[] {
    const drawn = curve === "nominal" || !borrowed.length ? chosen.instruments.filter((instrument) => isDrawn(curve, instrument)) : borrowed;
    return drawn
      .flatMap(({ key, maturity, hasCoupons }) => {
        const quote = otherByKey.get(key);
        const rate = rateOn(curve, quote);
        return rate === null ? [] : [{ key, maturity, hasCoupons, rate, contracts: quote!.contracts }];
      })
      .sort((first, second) => first.maturity.localeCompare(second.maturity));
  }
  return { nominal: drawnPoints("nominal"), real: drawnPoints("real"), implied: drawnPoints("implied") };
}

/** A curve on one day. */
export type DayPoints = { day: string; points: CurvePoint[] };

/** One curve on each of the days, for the bonds or contracts of the first one. */
export function curveOnDays([day, ...earlier]: CurveDay[], curve: CurveName): DayPoints[] {
  return [day, ...earlier].map((other) => ({ day: other.day, points: curvePoints(day, other)[curve] }));
}

/** One rate at a fixed term, or null when the day does not have it. */
export function termRate(day: CurveDay | undefined, years: number, curve: CurveName): number | null {
  return day?.terms.find((term) => term.years === years)?.[curve] ?? null;
}

/** Fixed columns avoid repeating point field names across curves and compared days. */
export type EncodedCurvePoint = [key: string, maturity: string, hasCoupons: boolean, rate: number, contracts: number | null];

export function encodeCurvePoints(points: CurvePoint[]): EncodedCurvePoint[] {
  return points.map(({ key, maturity, hasCoupons, rate, contracts }) => [key, maturity, hasCoupons, rate, contracts]);
}

export function decodeCurvePoints(points: EncodedCurvePoint[]): CurvePoint[] {
  return points.map(([key, maturity, hasCoupons, rate, contracts]) => ({ key, maturity, hasCoupons, rate, contracts }));
}
