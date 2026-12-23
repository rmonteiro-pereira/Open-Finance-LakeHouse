import { basisPointDifference, dateLabel, wholePoints } from "./numbers";
import { termRate, type CurveDay } from "./rate-curve";

type SlopeRow = { short: number; long: number; title: string; meaning: string };

/** The parts of the curve that the page measures, by their value in the address. */
export const SLOPES = {
  "1-2": { short: 1, long: 2, title: "2 menos 1 ano", meaning: "O que se espera do Copom nos próximos meses." },
  "2-5": { short: 2, long: 5, title: "5 menos 2 anos", meaning: "A medida mais usada. Negativa quer dizer curva invertida: o prazo longo paga menos que o curto." },
  "5-10": { short: 5, long: 10, title: "10 menos 5 anos", meaning: "O prêmio pedido para emprestar por muito tempo." },
} as const satisfies Record<string, SlopeRow>;
export type SlopeName = keyof typeof SLOPES;
export const SLOPE_NAMES = Object.keys(SLOPES) as SlopeName[];

/** Long rate minus short rate in basis points, with its decimals, or null when the curve does not reach one of the terms. */
export function slopeOn(day: CurveDay | undefined, name: SlopeName): number | null {
  const { short, long } = SLOPES[name];
  return basisPointDifference(termRate(day, long, "nominal"), termRate(day, short, "nominal"));
}

/** A curve is inverted when the number on screen, without decimals, is negative. */
export function isInverted(slope: number | null): boolean {
  return slope !== null && wholePoints(slope) < 0;
}

/** One column of the table of slopes: the day it reads, which is absent before the first one of the source. */
export type SlopeColumn = { title: string; day?: CurveDay };

/** Why some slopes of the table have no value, one sentence per column. */
export function missingSlopeReasons(columns: SlopeColumn[], firstDay: string): string[] {
  return columns.flatMap(({ title, day }) => {
    if (!day) return [`${title}: os dados desta fonte começam em ${dateLabel(firstDay)}.`];
    const missing = SLOPE_NAMES.filter((name) => slopeOn(day, name) === null).map((name) => SLOPES[name].title);
    if (!missing.length) return [];
    return [`${title}: sem dado para ${missing.join(", ")}; as cotações prefixadas deste dia não abrangem um dos prazos; não extrapolamos.`];
  });
}
