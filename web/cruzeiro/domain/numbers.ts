/** A published, nonempty observation in chronological order. */
export type Point = readonly [date: string, value: number];
/** Supported calendar windows. */
export type Period = "Tudo" | "2A" | "1A" | "6M";
/** Shift a date by calendar months, clamping to the destination month's last day. */
export function shiftMonths(date: string, months: number): string {
  const [year, month, day] = date.split("-").map(Number);
  const shifted = new Date(Date.UTC(year, month - 1 + months, 1));
  const lastDay = new Date(Date.UTC(shifted.getUTCFullYear(), shifted.getUTCMonth() + 1, 0)).getUTCDate();
  shifted.setUTCDate(Math.min(day, lastDay));
  return shifted.toISOString().slice(0, 10);
}
/** Shift a date by calendar days. */
export function shiftDays(date: string, days: number): string {
  const shifted = new Date(`${date}T12:00:00Z`);
  shifted.setUTCDate(shifted.getUTCDate() + days);
  return shifted.toISOString().slice(0, 10);
}
/** Calendar cutoff relative to the latest published observation. */
export function periodStart(rows: readonly Point[], period: Period): string | null {
  const months = { Tudo: 0, "2A": 24, "1A": 12, "6M": 6 }[period];
  return rows.length && months ? shiftMonths(rows[rows.length - 1][0], -months) : null;
}
/** Published observations strictly after the calendar cutoff, without a synthetic baseline. */
export function periodPoints(rows: readonly Point[], period: Period): Point[] {
  const start = periodStart(rows, period);
  if (!start) return [...rows];
  return rows.filter((row) => row[0] > start);
}
/** Extrema preserve intramonth observations and the first date of each tie. */
export function extremes(rows: readonly Point[]) {
  if (!rows.length) return null;
  let minimum = rows[0];
  let maximum = rows[0];
  for (const row of rows) {
    if (row[1] < minimum[1]) minimum = row;
    if (row[1] > maximum[1]) maximum = row;
  }
  return { minimum, maximum };
}
/** Last published value in each calendar month, without filling gaps. */
export function monthlyRows(rows: readonly Point[]): Point[] {
  const months = new Map<string, Point>();
  for (const row of rows) months.set(row[0].slice(0, 7), row);
  return [...months.values()];
}
/** Twelve-month change uses a calendar cutoff, never a row offset. */
export function change12(rows: readonly Point[], points: boolean): number | null {
  const latest = rows.at(-1);
  if (!latest) return null;
  const cutoff = shiftMonths(latest[0], -12);
  const previous = rows.findLast((row) => row[0] <= cutoff);
  if (!previous || (!points && previous[1] <= 0)) return null;
  return points ? latest[1] - previous[1] : (latest[1] / previous[1] - 1) * 100;
}
/** Monthly differences compare closes within the selected open calendar window. */
export function monthlyChanges(rows: readonly Point[], period: Period): Point[] {
  const monthly = monthlyRows(periodPoints(rows, period));
  return monthly.flatMap((row, index) => {
    if (!index) return [];
    return [[row[0], row[1] - monthly[index - 1][1]] as Point];
  });
}
/** Bars include the first monthly movement against the preceding published observation. */
export function monthlyBarChanges(rows: readonly Point[], period: Period): Point[] {
  const selected = periodPoints(rows, period);
  const monthly = monthlyRows(selected);
  const previous = rows.findLast((row) => row[0] < selected[0]?.[0]);
  return monthly.map((row, index) => [row[0], row[1] - (index ? monthly[index - 1][1] : (previous?.[1] ?? row[1]))]);
}
/** Calendar-year total uses compound monthly inflation or a prior-year baseline. */
export function yearTotal(rows: readonly Point[], year: number, kind: "inflation" | "points" | "relative"): number | null {
  const values = monthlyRows(rows).filter((row) => row[0].startsWith(String(year)));
  if (!values.length) return null;
  const currentYear = new Date().getUTCFullYear();
  const requiredMonths = year === currentYear ? Number(values.at(-1)![0].slice(5, 7)) : 12;
  if (values.length !== requiredMonths || values.some(([date], index) => Number(date.slice(5, 7)) !== index + 1)) return null;
  if (kind === "inflation") return (values.reduce((level, row) => level * (1 + row[1] / 100), 1) - 1) * 100;
  const previous = rows.findLast((row) => row[0] < `${year}-01-01`);
  if (!previous || (kind === "relative" && previous[1] <= 0)) return null;
  const latest = values[values.length - 1][1];
  return kind === "points" ? latest - previous[1] : (latest / previous[1] - 1) * 100;
}
/** Rounded equal-step axis, with enough decimals to represent every tick exactly. */
export function roundAxis(values: number[], count = 4) {
  const low = Math.min(...values);
  const high = Math.max(...values);
  const span = high - low || Math.abs(high) || 1;
  const rough = (span * 1.08) / count;
  const magnitude = 10 ** Math.floor(Math.log10(rough));
  const factor = [1, 2, 2.5, 4, 5, 10].reduce((best, candidate) => (Math.abs(candidate * magnitude - rough) < Math.abs(best * magnitude - rough) ? candidate : best));
  let step = factor * magnitude;
  let minimum = Math.floor(low / step) * step;
  let maximum = Math.ceil((high + span * 0.08) / step) * step;
  if (count === 2) {
    minimum = Math.floor(low / (step / 2)) * (step / 2);
    while (minimum + 2 * step < high + span * 0.08) step *= 2;
    maximum = minimum + 2 * step;
  }
  if (maximum === minimum) maximum += step;
  const ticks = Array.from({ length: Math.round((maximum - minimum) / step) + 1 }, (_, index) => Number((minimum + index * step).toPrecision(12)));
  let digits = 0;
  while (digits < 12 && [step, minimum].some((value) => Math.abs(value * 10 ** digits - Math.round(value * 10 ** digits)) > 1e-8)) digits++;
  return { minimum, maximum, step, ticks, digits };
}
// Building an Intl formatter is far slower than using one, and a page formats hundreds of values, so each is built once.
const numberFormats = new Map<number, Intl.NumberFormat>();
function numberFormat(digits: number): Intl.NumberFormat {
  let format = numberFormats.get(digits);
  if (!format) {
    format = new Intl.NumberFormat("pt-BR", { minimumFractionDigits: digits, maximumFractionDigits: digits });
    numberFormats.set(digits, format);
  }
  return format;
}
const publicationFormat = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "short", timeZone: "America/Sao_Paulo" });
const shortMonthFormat = new Intl.DateTimeFormat("pt-BR", { month: "short", year: "2-digit", timeZone: "UTC" });
/** Portuguese numeric text that preserves small nonzero changes. */
export function number(value: number | null | undefined, digits = 2): string {
  if (value == null || !Number.isFinite(value)) return "sem dado";
  return numberFormat(digits).format(value);
}
/** The moment a snapshot was published, in São Paulo time: "17/12/2026, 15:38". */
export function publicationLabel(isoDate: string): string {
  return publicationFormat.format(new Date(isoDate));
}
/** A month and two-digit year such as "dez/26", for monthly observation dates. */
export function shortMonthLabel(date: string): string {
  return shortMonthFormat.format(new Date(date)).replace(" de ", "/").replace(".", "");
}
/** Shared unit-aware formatter for published values. */
export function formatValue(unit: string, value: number | null | undefined, digits = 2): string {
  if (value == null || !Number.isFinite(value)) return "sem dado";
  if (unit === "brl") return `R$ ${number(value, digits)}`;
  if (unit === "usd_million") return `US$ ${number(value / 1000, 1)} bi`;
  if (unit === "brl_million") return `R$ ${number(value / 1000000, 2)} tri`;
  if (unit === "basis_points") return basisPointText(value);
  if (unit.startsWith("percent")) return `${number(value, digits)}%`;
  return `${number(value, digits)} índice`;
}
/** Negative numbers with the minus sign of mathematics, which is easier to see than a hyphen. Hyphens inside words stay. */
export function withMinusSign(text: string): string {
  return text.replace(/-(?=\d)/, "−");
}
/** A change in basis points without its decimals. Halves go away from zero, so a rise and a fall round alike. */
export function wholePoints(change: number): number {
  return Math.sign(change) * Math.round(Math.abs(change)) || 0;
}
/** A change in whole basis points with its sign: "+25", "−25" or "0". */
export function signedPoints(change: number): string {
  const rounded = wholePoints(change);
  return (rounded > 0 ? "+" : "") + withMinusSign(number(rounded, 0));
}
function powerOfTen(exponent: number): bigint {
  return BigInt("1" + "0".repeat(exponent));
}
/** A decimal number as a whole count of its last decimal place. Very large and very small numbers are written with an exponent, which moves that place. */
function decimalUnits(value: number): { units: bigint; places: number } | null {
  if (!Number.isFinite(value)) return null;
  const [mantissa, exponent = "0"] = String(value).split("e");
  const [whole, fraction = ""] = mantissa.split(".");
  const places = fraction.length - Number(exponent);
  const units = BigInt(whole + fraction);
  return places < 0 ? { units: units * powerOfTen(-places), places: 0 } : { units, places };
}
/**
 * The change between two rates in whole basis points, with halves rounded away from zero, or null without both rates.
 * It works on the published decimals, because a binary subtraction can put a half on the wrong side.
 */
export function basisPointChange(current: number | null | undefined, previous: number | null | undefined): number | null {
  const now = decimalUnits(current ?? NaN);
  const before = decimalUnits(previous ?? NaN);
  if (!now || !before) return null;
  const places = Math.max(now.places, before.places, 2);
  const difference = now.units * powerOfTen(places - now.places) - before.units * powerOfTen(places - before.places);
  const isFall = difference < BigInt(0);
  const size = isFall ? -difference : difference;
  const two = BigInt(2);
  const unitsPerPoint = powerOfTen(places - 2);
  const rounded = Number((size * two + unitsPerPoint) / (unitsPerPoint * two));
  return isFall && rounded ? -rounded : rounded;
}
/**
 * The change between two rates in basis points with its decimals, for a drawing or for a further subtraction, or null without both rates.
 * Four decimals clear the noise of the binary subtraction, which could otherwise put a half on the wrong side.
 */
export function basisPointDifference(current: number | null | undefined, previous: number | null | undefined): number | null {
  if (current == null || previous == null) return null;
  return Number(((current - previous) * 100).toFixed(4));
}
/** "ponto-base" for one, "pontos-base" for every other count. */
export function basisPointUnit(points: number): string {
  return Math.abs(points) === 1 ? "ponto-base" : "pontos-base";
}
/** A change in basis points in words: "+25 pontos-base", "−1 ponto-base" or "sem dado". */
export function basisPointText(change: number | null | undefined): string {
  if (change == null || !Number.isFinite(change)) return "sem dado";
  return `${signedPoints(change)} ${basisPointUnit(wholePoints(change))}`;
}
/** A yearly rate in words, or "sem dado". */
export function rateText(rate: number | null | undefined): string {
  return withMinusSign(formatValue("percent", rate));
}
/** A price or a change of price in words. The space does not break, so the sign and the number stay together. */
export function priceText(price: number | null | undefined): string {
  return withMinusSign(formatValue("brl", price)).replace("R$ ", "R$\u00a0");
}
/** Signed change with a direction that does not rely on colour. */
export function formatChange(value: number | null, points = true): string {
  if (value === null) return "Sem base em 12 meses";
  if (value === 0) return "sem mudança";
  const digits = Math.abs(value) >= 0.005 ? 2 : Math.max(2, Math.min(8, Math.ceil(-Math.log10(Math.abs(value))) + 1));
  return `${value > 0 ? "▲" : "▼"} ${number(Math.abs(value), digits)}${points ? " p.p." : "%"}`;
}
/** Date label independent of the viewer's timezone. */
export function dateLabel(date: string | null | undefined): string {
  return date ? date.slice(0, 10).split("-").reverse().join("/") : "sem data";
}
/** The same date with a two-digit year, for tables and chips: "18/12/26". */
export function shortDateLabel(date: string): string {
  return dateLabel(date).slice(0, 6) + date.slice(2, 4);
}

/** Decimal places needed to distinguish ticks after a unit scale, without trailing zeros. */
export function axisTickDigits(step: number): number {
  let digits = 0;
  while (digits < 12 && Math.abs(step * 10 ** digits - Math.round(step * 10 ** digits)) > 1e-8) digits++;
  return digits;
}
