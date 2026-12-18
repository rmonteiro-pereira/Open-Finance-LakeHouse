import type { TreasuryQuote, TreasuryFlowRow } from "./treasury-rows";
import { parseBondKey, treasuryIndexer, type TreasuryBond } from "./treasury-bonds";

/** Quotes at one common date, grouped by product so coupon bonds and principal strips stay separate. */
export function buildTreasuryCurve(quotes: TreasuryQuote[], date: string): Record<string, TreasuryQuote[]> {
  const groups: Record<string, TreasuryQuote[]> = {};
  for (const quote of quotes) {
    if (quote.source !== "tesouro_direto" || quote.date !== date || quote.maturity <= date || quote.yield === null) continue;
    (groups[quote.bond] ??= []).push(quote);
  }
  for (const group of Object.values(groups)) group.sort((first, second) => first.maturity.localeCompare(second.maturity));
  return groups;
}

/** One public row per bond, retaining old and unpriced bonds for their permanent detail addresses. */
export function treasuryBondSummaries(quotes: TreasuryQuote[], flows: TreasuryFlowRow[], latestDate: string): TreasuryBond[] {
  const bonds = new Map<string, TreasuryBond>();
  for (const flow of flows) {
    const identity = parseBondKey(flow.bond_key)!;
    bonds.set(flow.bond_key, { ...identity, name: flow.bond_type, indexer: treasuryIndexer(flow.bond_type), quoteDate: null, rate: null, buyRate: null, price: null });
  }
  for (const quote of quotes) {
    if (quote.source !== "tesouro_direto") continue;
    const previous = bonds.get(quote.bond_key);
    if (previous?.quoteDate && previous.quoteDate > quote.date) continue;
    const current = quote.date === latestDate;
    bonds.set(quote.bond_key, {
      ...parseBondKey(quote.bond_key)!,
      name: quote.bond,
      indexer: ({ prefixado: "Prefixado", ipca_plus: "IPCA +", selic: "Selic +" } as Record<string, string>)[quote.bond_type] ?? treasuryIndexer(quote.bond),
      quoteDate: quote.date,
      rate: current ? quote.yield : null,
      buyRate: current ? quote.buy_rate : null,
      price: current ? quote.sell_price : null,
    });
  }
  return [...bonds.values()].sort((first, second) => first.maturity.localeCompare(second.maturity) || first.name.localeCompare(second.name));
}
