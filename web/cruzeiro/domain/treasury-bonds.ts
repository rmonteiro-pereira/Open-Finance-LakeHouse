/** The published identity of a Tesouro Direto security. */
export type BondIdentity = { key: string; family: string; maturity: string };

/** Parse the pipeline's family:YYYY-MM-DD key without changing the security's identity. */
export function parseBondKey(key: string): BondIdentity | null {
  const match = /^([^:/?#]+):(\d{4}-\d{2}-\d{2})$/.exec(key);
  if (!match || match[1] !== match[1].trim()) return null;
  const maturity = new Date(`${match[2]}T00:00:00Z`);
  if (!Number.isFinite(maturity.getTime()) || maturity.toISOString().slice(0, 10) !== match[2]) return null;
  return { key, family: match[1], maturity: match[2] };
}

/** A public daily flow row; null means that kind of flow was not reported that day. */
export type TreasuryFlow = {
  date: string;
  bond_key: string;
  sale_quantity: number | null;
  sale_value: number | null;
  sale_unit_price: number | null;
  buyback_quantity: number | null;
  buyback_value: number | null;
};

/** Totals for published flow rows, preserving the distinction between zero and no observation. */
export type TreasuryFlowTotal = Omit<TreasuryFlow, "bond_key">;

function addReported(first: number | null, second: number | null): number | null {
  if (first === null) return second;
  if (second === null) return first;
  return first + second;
}

/** Aggregate one bond's sales and buybacks by date, with a quantity-weighted sale unit price. */
export function aggregateBondFlows(rows: TreasuryFlow[], bondKey: string): TreasuryFlowTotal[] {
  const byDate = new Map<string, TreasuryFlowTotal>();
  for (const row of rows) {
    if (row.bond_key !== bondKey) continue;
    const previous = byDate.get(row.date);
    const total: TreasuryFlowTotal = {
      date: row.date,
      sale_quantity: addReported(previous?.sale_quantity ?? null, row.sale_quantity),
      sale_value: addReported(previous?.sale_value ?? null, row.sale_value),
      sale_unit_price: null,
      buyback_quantity: addReported(previous?.buyback_quantity ?? null, row.buyback_quantity),
      buyback_value: addReported(previous?.buyback_value ?? null, row.buyback_value),
    };
    if (total.sale_quantity && total.sale_value !== null) total.sale_unit_price = total.sale_value / total.sale_quantity;
    byDate.set(row.date, total);
  }
  return [...byDate.values()].sort((first, second) => first.date.localeCompare(second.date));
}

/** A bond's public market metadata and latest quote; absent current prices are never carried forward. */
export type TreasuryBond = BondIdentity & {
  name: string;
  indexer: string;
  quoteDate: string | null;
  rate: number | null;
  buyRate: number | null;
  price: number | null;
};

/** The URL of a bond uses the pipeline key, encoded once as a path segment. */
export function treasuryBondPath(key: string): string {
  return `/renda-fixa/${encodeURIComponent(key)}`;
}

/** Bond names identify the indexer without combining rates with different remuneration. */
export function treasuryIndexer(name: string): string {
  if (/IPCA|RendA|Educa/i.test(name)) return "IPCA +";
  if (/Prefixado/i.test(name)) return "Prefixado";
  if (/Selic|Reserva/i.test(name)) return "Selic +";
  if (/IGPM/i.test(name)) return "IGP-M +";
  return "Outros";
}

/** Next route segments can retain percent encoding; decode once before validating the pipeline identity. */
export function parseBondAddress(segment: string): BondIdentity | null {
  try {
    return parseBondKey(decodeURIComponent(segment));
  } catch (error) {
    if (error instanceof URIError) return null;
    throw error;
  }
}
