import type { StockCompany } from "./stock-types";

/** The COTAHIST watchlist (fifteen codes): plain names and sectors for the codes the site is known to carry. This is our own conventional grouping, in the style of B3 sector names. It does not come from the data. */
const knownCompanies: Record<string, { name: string; sector: string }> = {
  PETR4: { name: "Petrobras PN", sector: "Petróleo e gás" },
  PETR3: { name: "Petrobras ON", sector: "Petróleo e gás" },
  PRIO3: { name: "PRIO ON", sector: "Petróleo e gás" },
  VALE3: { name: "Vale ON", sector: "Mineração" },
  GGBR4: { name: "Gerdau PN", sector: "Siderurgia" },
  SUZB3: { name: "Suzano ON", sector: "Papel e celulose" },
  ITUB4: { name: "Itaú Unibanco PN", sector: "Bancos" },
  BBDC4: { name: "Bradesco PN", sector: "Bancos" },
  BBAS3: { name: "Banco do Brasil ON", sector: "Bancos" },
  ITSA4: { name: "Itaúsa PN", sector: "Holding financeira" },
  B3SA3: { name: "B3 ON", sector: "Bolsa e serviços financeiros" },
  ABEV3: { name: "Ambev ON", sector: "Bebidas" },
  MGLU3: { name: "Magazine Luiza ON", sector: "Varejo" },
  RENT3: { name: "Localiza ON", sector: "Locação de veículos" },
  WEGE3: { name: "WEG ON", sector: "Bens industriais" },
};

/** Whether the code is on the watchlist. Only these codes are ever shown. */
export function isWatchlistCode(code: string): boolean {
  return Object.hasOwn(knownCompanies, code);
}

/** The company for a watchlist code. Callers check `isWatchlistCode` first. */
export function companyForCode(code: string): StockCompany {
  if (!isWatchlistCode(code)) throw new Error(`${code} is not on the stock watchlist`);
  return { code, ...knownCompanies[code] };
}

/** Every watchlist company in code order. The search uses this list, so it needs no price data. */
export function watchlistCompanies(): StockCompany[] {
  return Object.keys(knownCompanies).sort().map(companyForCode);
}

/** The stock the site opens on when no other is asked for. */
export const DEFAULT_STOCK_CODE = "PETR4";
