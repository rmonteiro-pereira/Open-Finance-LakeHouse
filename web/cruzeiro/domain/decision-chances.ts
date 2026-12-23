import { optionPrice, outlookOf, type CopomDay, type CopomMeeting } from "./copom-day";
import { decisionText } from "./decision-text";
import { chanceReason } from "./missing-expectations";
import { formatValue, number, shortDateLabel } from "./numbers";

/** How many meetings the page shows the chances of. */
const SHOWN_MEETINGS = 3;
/** The decisions with a row of their own, in basis points. The others share one row. */
const MAIN_CHANGES = [-50, -25, 0, 25, 50, 75];

export function chanceText(chance: number | null): string {
  return formatValue("percent", chance, 1);
}

/** The next three meetings with an option price or, on a day without any, the next three. */
export function chanceMeetings(day: CopomDay, meetings: CopomMeeting[]): CopomMeeting[] {
  const priced = meetings.filter(({ key }) => (outlookOf(day, key)?.total ?? null) !== null);
  return (priced.length ? priced : meetings).slice(0, SHOWN_MEETINGS);
}

/** The most likely decision of a meeting and its chance. Among equal chances the smallest change comes first. */
export function likeliestDecision(day: CopomDay | undefined, meeting: string): { change: number; chance: number } | null {
  const priced = (day?.prices ?? []).filter((option) => option.meeting === meeting && option.price > 0);
  const [likeliest] = priced.sort((first, second) => second.price - first.price || Math.abs(first.change) - Math.abs(second.change));
  return likeliest ? { change: likeliest.change, chance: likeliest.price } : null;
}

export type ChanceRow = { name: string; chance: number | null; earlier: number | null };
export type ChanceCard = {
  meeting: CopomMeeting;
  rows: ChanceRow[];
  /** Whether options were traded on the day, and the sum of their prices. */
  trade: string;
  earlierTrade: string;
};

/** The sum of prices with at most four decimals, without the noise of a binary addition. */
function priceSum(prices: number[]): number {
  return Number(prices.reduce((total, price) => total + price, 0).toFixed(4));
}

function changesListed(days: (CopomDay | undefined)[], meetings: CopomMeeting[]): number[] {
  const keys = meetings.map(({ key }) => key);
  const listed = days.flatMap((day) => (day?.prices ?? []).filter(({ meeting }) => keys.includes(meeting)).map(({ change }) => change));
  return [...new Set(listed)].sort((first, second) => first - second);
}

function contractsText(contracts: number, day: string): string {
  if (!contracts) return `Sem negócio em ${shortDateLabel(day)}.`;
  return `${number(contracts, 0)} ${contracts === 1 ? "contrato" : "contratos"} em ${shortDateLabel(day)}.`;
}

/** What was traded in the options of a meeting, or that there is no price and why. */
function tradeText(day: CopomDay | undefined, meeting: string): string {
  const outlook = outlookOf(day, meeting);
  if (!day || !outlook) return "sem dado";
  if (outlook.total !== null) return `${contractsText(outlook.contracts, day.day)} Soma ${chanceText(outlook.total)}.`;
  const isListed = outlook.chanceMissing !== null && outlook.chanceMissing !== "no_options";
  return isListed ? `sem dado. ${chanceReason(outlook.chanceMissing)}` : "sem dado";
}

/** The chances of the shown meetings on a day and on an earlier one. Every card lists the same decisions, in the same order. */
export function chanceCards(day: CopomDay, earlier: CopomDay | undefined, meetings: CopomMeeting[]): ChanceCard[] {
  const changes = changesListed([day, earlier], meetings);
  const others = changes.filter((change) => !MAIN_CHANGES.includes(change));
  function othersChance(from: CopomDay | undefined, meeting: string): number | null {
    const prices = others.flatMap((change) => optionPrice(from, meeting, change) ?? []);
    return prices.length ? priceSum(prices) : null;
  }
  return meetings.map((meeting) => {
    const { key } = meeting;
    const rows = changes
      .filter((change) => MAIN_CHANGES.includes(change))
      .map((change): ChanceRow => ({ name: decisionText(change), chance: optionPrice(day, key, change), earlier: optionPrice(earlier, key, change) }));
    if (others.length) rows.push({ name: "Outras decisões", chance: othersChance(day, key), earlier: othersChance(earlier, key) });
    return { meeting, rows, trade: tradeText(day, key), earlierTrade: tradeText(earlier, key) };
  });
}
