import type { StockCompany } from "./stock-types";

/** The COTAHIST watchlist: plain names and sectors for the codes the site is known to carry. This is our own conventional grouping, in the style of B3 sector names. It does not come from the data. */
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

const UNKNOWN_SECTOR = "Outros";

/** A company for a code. A code missing from the map shows its code alone. */
export function companyForCode(code: string): StockCompany {
  const known = knownCompanies[code];
  return { code, name: known?.name ?? code, sector: known?.sector ?? UNKNOWN_SECTOR };
}

/** The stock the site opens on when no other is asked for. */
export const DEFAULT_STOCK_CODE = "PETR4";
