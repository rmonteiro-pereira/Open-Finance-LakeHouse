import { diRateOf, medianOf, meetingName, meetingPlace, type CopomDay, type CopomMeeting } from "./copom-day";
import { chanceText, likeliestDecision } from "./decision-chances";
import { dayWithoutChances, dayWithoutFocus } from "./missing-expectations";
import { basisPointChange, basisPointDifference, basisPointUnit, number, rateText } from "./numbers";

const LONG_DATE = new Intl.DateTimeFormat("pt-BR", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
const LONG_MONTH = new Intl.DateTimeFormat("pt-BR", { month: "long", year: "numeric", timeZone: "UTC" });

/** The least fall between two medians that counts as a cut, in basis points. */
const CUT = -25;

type OpeningFacts = {
  shown: CopomDay;
  selic: number | null;
  meetings: CopomMeeting[];
  /** The last meeting with a known date, whose rate closes the year. */
  yearEnd: string;
  /** The day compared, which is absent before the first published one. */
  earlier?: CopomDay;
  /** How long before it is: "1 mês". */
  distance: string;
};

function longName({ key, date }: CopomMeeting, format: Intl.DateTimeFormat): string {
  return date ? format.format(new Date(date)) : meetingName({ key, date });
}

/** The first meeting for which the survey expects a rate at least a quarter of a point below the one before. */
function firstCut({ shown, selic, meetings }: OpeningFacts): CopomMeeting | undefined {
  let previous = selic;
  for (const meeting of meetings) {
    const median = medianOf(shown, meeting.key);
    if (median === null) continue;
    const change = basisPointDifference(median, previous);
    if (change !== null && change <= CUT) return meeting;
    previous = median;
  }
  return undefined;
}

function moveText(change: number, selic: number | null): string {
  if (change === 0) return selic === null ? "manter a Selic" : `manter a Selic em ${rateText(selic)}`;
  return `${change < 0 ? "cortar" : "subir"} a Selic em ${number(Math.abs(change) / 100)} pontos percentuais`;
}

function decisionSentence({ shown, selic, meetings: [next] }: OpeningFacts): string {
  if (!next) return "Sem data de reunião divulgada.";
  const meeting = `a reunião de ${longName(next, LONG_DATE)}`;
  const missing = dayWithoutChances(shown);
  // The reason is a sentence of its own elsewhere, so here it loses its full stop.
  if (missing) return `${missing.slice(0, -1)}, então não há chance para ${meeting}.`;
  const likeliest = likeliestDecision(shown, next.key);
  if (!likeliest) return `Para ${meeting}, não há opções desta reunião no arquivo do dia.`;
  return `Para ${meeting}, as opções dão ${chanceText(likeliest.chance)} de chance de ${moveText(likeliest.change, selic)}.`;
}

function focusSentence(facts: OpeningFacts): string {
  const { shown, earlier, distance, yearEnd } = facts;
  const missing = dayWithoutFocus(shown);
  if (missing) return missing;
  const { year } = meetingPlace(yearEnd);
  const rate = medianOf(shown, yearEnd);
  const before = medianOf(earlier, yearEnd);
  const comparison = before === null ? "a comparação não tem dado" : `há ${distance}, esperava ${rateText(before)}`;
  if (rate === null) return `O Focus não tem previsão para o fim de ${year}; ${comparison}.`;
  const cut = firstCut(facts);
  const expected = cut ? `espera o próximo corte em ${longName(cut, LONG_MONTH)}` : "não espera corte nas reuniões disponíveis";
  const end = cut && meetingPlace(cut.key).year === year ? "no fim daquele ano" : `no fim de ${year}`;
  return `O Focus ${expected} e ${rateText(rate)} ${end}; ${comparison}.`;
}

function gapText(gap: number | null): string {
  if (gap === null) return "";
  if (gap === 0) return ", igual ao Focus após o arredondamento";
  return `, ${number(Math.abs(gap), 0)} ${basisPointUnit(gap)} ${gap < 0 ? "abaixo" : "acima"} do Focus`;
}

function diSentence({ shown, yearEnd }: OpeningFacts): string {
  const rate = diRateOf(shown, yearEnd);
  if (rate === null) return "O DI não tem dado para a reunião de dezembro.";
  return `O DI embute ${rateText(rate)} (estimativa) para a mesma reunião de dezembro${gapText(basisPointChange(rate, medianOf(shown, yearEnd)))}.`;
}

/** The first sentences of the page: the likeliest decision, what the survey expects, and what the DI futures say of the same meeting. */
export function copomOpeningSentence(facts: OpeningFacts): string {
  return [decisionSentence(facts), focusSentence(facts), diSentence(facts)].join(" ");
}
