export const HEAVY_BOND_ADDRESS =
  "/renda-fixa/titulos?type=ipca&period=5A&bond=NTN-B+Principal%3A2028-08-15&others=NTN-B+Principal%3A2029-05-15%2CNTN-B+Principal%3A2030-08-15%2CNTN-B+Principal%3A2031-05-15";

export const RATE_PAGE_ADDRESSES = [
  { address: "/renda-fixa/titulos", ceiling: 44028, flightCeiling: 24980 },
  { address: HEAVY_BOND_ADDRESS, ceiling: 59416, flightCeiling: 39769 },
  { address: "/renda-fixa/curva", ceiling: 56171, flightCeiling: 35725 },
  { address: "/renda-fixa/curva?view=many", ceiling: 56043, flightCeiling: 35625 },
  { address: "/renda-fixa/curva?source=tesouro&period=5A", ceiling: 60000, flightCeiling: 41721 },
  { address: "/renda-fixa/curva?source=tesouro&curve=implied&period=5A", ceiling: 60000, flightCeiling: 42350 },
  { address: "/renda-fixa/copom", ceiling: 60000, flightCeiling: 42019 },
  { address: "/renda-fixa/copom?meeting=R2%2F2027", ceiling: 60000, flightCeiling: 41949 },
];
