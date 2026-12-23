import { FAILED_READ_LIFE, readOrNull } from "./failed-read";
import { scheduleBondWarmup } from "./warm-up";
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { readTreasuryDay, readTreasuryRelease, readTreasurySummary, getLatestManifestPath } from "./snapshot";
import { buildTreasuryCurve, treasuryBondSummaries } from "../cruzeiro/domain/treasury-curve";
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

/** Read a day or a history of the bonds page, or log which one failed and give null, so that the page keeps its controls. */
function readBondsOrNull<Value>(read: () => Promise<Value>, about: { manifestPath: string; part: "day" | "history"; key: string }): Promise<Value | null> {
  return readOrNull(read, { event: "treasury_table_unavailable", ...about });
}

/** Cache the quoted bonds of one trade date, or null when it could not be read. The caller asks only for days that the release lists. */
export async function getTreasuryDayAt(manifestPath: string, day: string): Promise<DayBond[] | null> {
  "use cache";
  cacheLife("max");
  const read = await readBondsOrNull(() => readTreasuryDay(manifestPath, day), { manifestPath, part: "day", key: day });
  if (read === null) {
    cacheLife(FAILED_READ_LIFE);
    return null;
  }
  const { quotes, bondDays } = read;
  const unknown = unknownProducts(quotes);
  if (unknown.length) console.warn(`The bonds page has no type for: ${unknown.join(", ")}`);
  return treasuryDay(quotes, bondDays);
}

/** The history of one bond for the bonds page, or null when it could not be read. The cache entry is the one of the page of the bond, which shows an error instead. */
export async function getBondHistoryOrNull(manifestPath: string, bondKey: string): Promise<BondHistoryRows | null> {
  // This entry is cached elsewhere, so in production its error arrives without a message. Next logs the original beside it.
  const packed = await readBondsOrNull(() => getTreasuryHistoryAt(manifestPath, bondKey), { manifestPath, part: "history", key: bondKey });
  return packed === null ? null : treasuryHistory(packed, bondKey);
}

/** The bonds that the Treasury was already selling on a day, never quoted and not matured. Their first sale stands for a first quote. Null when one of their histories could not be read. */
export async function getUnquotedBondsAt(manifestPath: string, bonds: TreasuryBond[], day: string): Promise<DayBond[] | null> {
  const candidates = bonds.filter((bond) => bond.quoteDate === null && bond.maturity > day);
  const histories = await Promise.all(candidates.map((bond) => getBondHistoryOrNull(manifestPath, bond.key)));
  if (histories.includes(null)) return null;
  return candidates.flatMap((bond, index) => {
    const firstSale = firstSaleDate(histories[index]?.flows ?? []);
    return firstSale !== null && firstSale <= day ? (unquotedBond(bond) ?? []) : [];
  });
}

function firstSaleDate(flows: TreasuryFlow[]): string | null {
  const saleDates = flows.filter((flow) => flow.sale_quantity !== null).map((flow) => flow.date);
  return saleDates.sort()[0] ?? null;
}

type QuoteHistoryPoint = Pick<TreasuryQuote, "date" | "yield" | "buy_rate" | "sell_price">;
type BondHistoryRows = { quotes: QuoteHistoryPoint[]; flows: TreasuryFlow[] };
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
export function treasuryHistory(packed: string, bondKey: string): BondHistoryRows {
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
