/**
 * A deadline counts days from the date of the observation, which for a monthly number is the first day of its month.
 * Credit, public finance and unemployment come out about a month after their month ends, so in 2025 and 2026 the newest value was up to 94 days old.
 * Ipea copies the public balance a week later, about 98 days. Longer waits, such as unemployment in September 2025, were delays of the source.
 */
const NEXT_MONTH_RELEASE_DAYS = 105;

/** Portuguese labels and publication deadlines for the public series. */
export const seriesMetadata: Record<string, { display_name: string; sgs_code: number | null; deadline_days: number; layer: string }> = {
  credito_total: {
    display_name: "Crédito total",
    sgs_code: 20539,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  divida_pib: {
    display_name: "Dívida pública bruta",
    sgs_code: 13762,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  dlsp_pib: {
    display_name: "Dívida líquida do setor público",
    sgs_code: 4513,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  eur_brl: {
    display_name: "Euro",
    sgs_code: 21619,
    deadline_days: 7,
    layer: "prata",
  },
  focus_cambio_fim_ano: {
    display_name: "Dólar — expectativa para o fim do ano",
    sgs_code: null,
    deadline_days: 10,
    layer: "prata",
  },
  focus_ipca_12m: {
    display_name: "IPCA — expectativa para 12 meses",
    sgs_code: null,
    deadline_days: 10,
    layer: "prata",
  },
  focus_selic_fim_ano: {
    display_name: "Selic — expectativa para o fim do ano",
    sgs_code: null,
    deadline_days: 10,
    layer: "prata",
  },
  ibc_br: {
    display_name: "IBC-Br — atividade econômica",
    sgs_code: 24364,
    // The slowest of the monthly series: November 2025 stayed the newest until 19 February 2026, 110 days.
    deadline_days: 115,
    layer: "prata",
  },
  ibge: {
    display_name: "Desemprego",
    sgs_code: null,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  inadimplencia_pf: {
    display_name: "Inadimplência de pessoas físicas",
    sgs_code: 21084,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  inadimplencia_pj: {
    display_name: "Inadimplência de empresas",
    sgs_code: 21086,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  inpc: {
    display_name: "INPC",
    sgs_code: 188,
    deadline_days: 75,
    layer: "prata",
  },
  ipca: {
    display_name: "IPCA",
    sgs_code: 433,
    deadline_days: 75,
    layer: "prata",
  },
  ipca_15: {
    display_name: "IPCA-15",
    sgs_code: 7478,
    deadline_days: 75,
    layer: "prata",
  },
  ipca_nucleo_dp: {
    display_name: "IPCA — núcleo por dupla ponderação",
    sgs_code: 16122,
    deadline_days: 75,
    layer: "prata",
  },
  ipca_nucleo_ex3: {
    display_name: "IPCA — núcleo por exclusão EX3",
    sgs_code: 27839,
    deadline_days: 75,
    layer: "prata",
  },
  ipca_nucleo_ma: {
    display_name: "IPCA — núcleo por médias aparadas sem suavização",
    sgs_code: 16121,
    deadline_days: 75,
    layer: "prata",
  },
  ipca_nucleo_ms: {
    display_name: "IPCA — núcleo por médias aparadas com suavização",
    sgs_code: 11427,
    deadline_days: 75,
    layer: "prata",
  },
  ipea_divida_liquida: {
    display_name: "Dívida líquida do governo",
    sgs_code: null,
    // The IMF publishes the debt of a year in April of the next one, so the value dated January 2025 stays the newest until April 2027.
    deadline_days: 860,
    layer: "prata",
  },
  ipea_nfsp_primario: {
    display_name: "Resultado primário do setor público",
    sgs_code: null,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  ipea_pib: {
    display_name: "PIB a preços correntes",
    sgs_code: null,
    // November 2026 came out on 15 December, when the newest value, of October, was 75 days old.
    deadline_days: 90,
    layer: "prata",
  },
  over: {
    display_name: "Selic — taxa anualizada",
    sgs_code: 1178,
    deadline_days: 7,
    layer: "prata",
  },
  poupanca: {
    display_name: "Poupança",
    sgs_code: 195,
    deadline_days: 75,
    layer: "prata",
  },
  reservas_internacionais: {
    display_name: "Reservas internacionais",
    sgs_code: 13621,
    deadline_days: 7,
    layer: "prata",
  },
  resultado_primario: {
    display_name: "Resultado primário do setor público",
    sgs_code: 4649,
    deadline_days: NEXT_MONTH_RELEASE_DAYS,
    layer: "prata",
  },
  selic: {
    display_name: "Selic — taxa diária",
    sgs_code: 11,
    deadline_days: 7,
    layer: "prata",
  },
  selic_meta: {
    display_name: "Meta da taxa Selic",
    sgs_code: 432,
    deadline_days: 7,
    layer: "prata",
  },
  tlp: {
    display_name: "TLP",
    sgs_code: 27572,
    deadline_days: 75,
    layer: "prata",
  },
  tr: {
    display_name: "TR",
    sgs_code: 7811,
    deadline_days: 75,
    layer: "prata",
  },
  usd_brl: {
    display_name: "Dólar",
    sgs_code: 1,
    deadline_days: 7,
    layer: "prata",
  },
  usd_brl_compra: {
    display_name: "Dólar — compra PTAX",
    sgs_code: 10813,
    deadline_days: 7,
    layer: "prata",
  },
};

/** Portuguese source names used throughout the public screens. */
export const sourceNames: Record<string, string> = { bacen_sgs: "Banco Central", bacen_focus: "Banco Central", ibge: "IBGE", ipea: "Ipea", calculated: "Cruzeiro" };

/** Human-readable units. */
export const unitNames: Record<string, string> = { percent: "%", percent_per_year: "% a.a.", brl: "R$", brl_million: "R$ milhões", usd_million: "US$ milhões", index: "índice" };
/** Calendar frequencies in Portuguese. */
export const frequencyNames: Record<string, string> = { daily: "diária", weekly: "semanal", monthly: "mensal", annual: "anual", quarterly: "trimestral" };
/** Catalog families. */
export const familyNames: Record<string, string> = { rates: "Juros", inflation: "Inflação", fx: "Câmbio", fiscal: "Fiscal", credit: "Crédito", activity: "Atividade", market: "Trabalho" };

/** The approved optional catalog columns in their original order. */
export const columnLabels: Record<string, string> = { source: "Fonte", family: "Família", value: "Último valor", change: "12\u00a0meses", trend: "Tendência", seen: "Publicação", status: "Estado" };
