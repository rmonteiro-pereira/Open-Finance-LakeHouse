import type { StockCompany } from "./stock-types";

/** The COTAHIST watchlist: plain names and sectors for the codes the site is known to carry. Sectors are the usual market groupings. */
const knownCompanies: Record<string, { name: string; sector: string }> = {
  PETR4: { name: "Petrobras PN", sector: "Petróleo e gás" },
  PETR3: { name: "Petrobras ON", sector: "Petróleo e gás" },
  PRIO3: { name: "PRIO ON", sector: "Petróleo e gás" },
  VALE3: { name: "Vale ON", sector: "Mineração e siderurgia" },
  GGBR4: { name: "Gerdau PN", sector: "Mineração e siderurgia" },
  SUZB3: { name: "Suzano ON", sector: "Papel e celulose" },
  ITUB4: { name: "Itaú Unibanco PN", sector: "Bancos e finanças" },
  BBDC4: { name: "Bradesco PN", sector: "Bancos e finanças" },
  BBAS3: { name: "Banco do Brasil ON", sector: "Bancos e finanças" },
  ITSA4: { name: "Itaúsa PN", sector: "Bancos e finanças" },
  B3SA3: { name: "B3 ON", sector: "Bancos e finanças" },
  ABEV3: { name: "Ambev ON", sector: "Consumo" },
  MGLU3: { name: "Magazine Luiza ON", sector: "Consumo" },
  RENT3: { name: "Localiza ON", sector: "Consumo" },
  WEGE3: { name: "WEG ON", sector: "Indústria" },
};

const UNKNOWN_SECTOR = "Outros";

/** A company for a code. A code missing from the map shows its code alone. */
export function companyForCode(code: string): StockCompany {
  const known = knownCompanies[code];
  return { code, name: known?.name ?? code, sector: known?.sector ?? UNKNOWN_SECTOR };
}

/** The stock the site opens on when no other is asked for. */
export const DEFAULT_STOCK_CODE = "PETR4";
