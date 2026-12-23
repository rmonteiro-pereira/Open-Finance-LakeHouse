import { scheduleBondWarmup } from "./warm-up";
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { readCopomDecisions, readTreasuryDay, readTreasuryRelease, readTreasurySummary, getLatestManifestPath } from "./snapshot";
import { buildTreasuryCurve, treasuryBondSummaries } from "../cruzeiro/domain/treasury-curve";
import type { CopomDecision } from "../cruzeiro/domain/copom-decisions";
import { treasuryDay, unknownProducts, unquotedBond, type DayBond } from "../cruzeiro/domain/treasury-day";
import type { TreasuryBond, TreasuryFlow } from "../cruzeiro/domain/treasury-bonds";
import type { TreasuryQuote, TreasuryFlowRow } from "../cruzeiro/domain/treasury-rows";

async function currentTreasuryPath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");
  const path = await getLatestManifestPath();
  await getTreasuryReleaseAt(path);
  return path;
}

/** Pin all quote, curve and flow reads to one immutable release, renewed in the background. */
export async function getTreasuryReleasePath(): Promise<string> {
  await connection();
  const path = await currentTreasuryPath();
  const release = await getTreasuryReleaseAt(path);
  scheduleBondWarmup(
    path,
    release.bonds.map((bond) => bond.key),
  );
  return path;
}

/** Cache only bond metadata, the days with quotes and the latest curve for each immutable release. */
export async function getTreasuryReleaseAt(manifestPath: string) {
  "use cache";
  cacheLife("max");
  const release = await readTreasurySummary(manifestPath);
  return {
    generatedAt: release.generatedAt,
    latestDate: release.latestDate,
    quoteDays: release.quoteDays,
    bonds: treasuryBondSummaries(release.quotes, release.flows, release.latestDate),
    curve: buildTreasuryCurve(release.currentQuotes, release.latestDate),
    flowBondKeys: release.flows.map((flow) => flow.bond_key),
  };
}

/** Cache one bond's compact history independently so the list never loads any history. */
export async function getTreasuryHistoryAt(manifestPath: string, bondKey: string): Promise<string> {
  "use cache";
  cacheLife("max");
  const history = await readTreasuryRelease(manifestPath, bondKey);
  history.quotes.sort((first, second) => first.date.localeCompare(second.date));
  return packTreasuryHistory(history);
}

/** Cache the quoted bonds of one trade date. The caller asks only for days that the release lists. */
export async function getTreasuryDayAt(manifestPath: string, day: string): Promise<DayBond[]> {
  "use cache";
  cacheLife("max");
  const { quotes, bondDays } = await readTreasuryDay(manifestPath, day);
  const unknown = unknownProducts(quotes);
  if (unknown.length) console.warn(`The bonds page has no type for: ${unknown.join(", ")}`);
  return treasuryDay(quotes, bondDays);
}

/** The bonds that the Treasury was already selling on a day, never quoted and not matured. Their first sale stands for a first quote. */
export async function getUnquotedBondsAt(manifestPath: string, bonds: TreasuryBond[], day: string): Promise<DayBond[]> {
  const candidates = bonds.filter((bond) => bond.quoteDate === null && bond.maturity > day);
  const firstSales = await Promise.all(candidates.map((bond) => getFirstSaleAt(manifestPath, bond.key)));
  return candidates.flatMap((bond, index) => {
    const firstSale = firstSales[index];
    return firstSale !== null && firstSale <= day ? (unquotedBond(bond) ?? []) : [];
  });
}

async function getFirstSaleAt(manifestPath: string, bondKey: string): Promise<string | null> {
  const { flows } = treasuryHistory(await getTreasuryHistoryAt(manifestPath, bondKey), bondKey);
  const saleDates = flows.filter((flow) => flow.sale_quantity !== null).map((flow) => flow.date);
  return saleDates.sort()[0] ?? null;
}

/** Cache the Copom decisions of one release. */
export async function getCopomDecisionsAt(manifestPath: string): Promise<CopomDecision[]> {
  "use cache";
  cacheLife("max");
  return readCopomDecisions(manifestPath);
}

type QuoteHistoryPoint = Pick<TreasuryQuote, "date" | "yield" | "buy_rate" | "sell_price">;
type PackedHistory = {
  quotes: [string, number | null, number | null, number | null][];
  flows: [string, number | null, number | null, number | null, number | null, number | null][];
};

function packTreasuryHistory(history: { quotes: TreasuryQuote[]; flows: TreasuryFlowRow[] }): string {
  const packed: PackedHistory = {
    quotes: history.quotes.map((row) => [row.date, row.yield, row.buy_rate, row.sell_price]),
    flows: history.flows.map((row) => [row.date, row.sale_quantity, row.sale_value, row.sale_unit_price, row.buyback_quantity, row.buyback_value]),
  };
  return JSON.stringify(packed);
}

/** Decode only one bond's full server-side history from the compact cached rows. */
export function treasuryHistory(packed: string, bondKey: string): { quotes: QuoteHistoryPoint[]; flows: TreasuryFlow[] } {
  const history: PackedHistory = JSON.parse(packed);
  return {
    quotes: history.quotes.map(([date, yieldRate, buyRate, sellPrice]) => ({ date, yield: yieldRate, buy_rate: buyRate, sell_price: sellPrice })),
    flows: history.flows.map(([date, saleQuantity, saleValue, saleUnitPrice, buybackQuantity, buybackValue]) => ({
      date,
      bond_key: bondKey,
      sale_quantity: saleQuantity,
      sale_value: saleValue,
      sale_unit_price: saleUnitPrice,
      buyback_quantity: buybackQuantity,
      buyback_value: buybackValue,
    })),
  };
}
