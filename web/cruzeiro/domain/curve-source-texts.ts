import { dateLabel } from "./numbers";
import type { CurveSource } from "./rate-curve";

type SourceTexts = {
  name: string;
  /** The line under the title. */
  closing: (day: string) => string;
  /** Under the title of the forward rates, after the sentence that every source has. */
  forwardNote: string;
  /** Why a term of the table has no rate. */
  missingTerm: string;
  /** Why a bond or contract has no rate on one of the days compared. */
  missingQuote: string;
};

/** Why a day has no real rate and no implied inflation at all. */
export const MISSING_REAL_REASON = "O arquivo da B3 deste dia veio sem os contratos de DAP.";

/** What the page says differently about each source. */
export const SOURCE_TEXTS: Record<CurveSource, SourceTexts> = {
  di: {
    name: "DI futuro",
    closing: (day) => `DI futuro: contratos da B3 que fixam o juro até uma data. Taxas de ajuste de ${dateLabel(day)}.`,
    forwardNote: "",
    missingTerm: "Sem dado: a tela usa contratos de juro real (DAP) com mais de 1 ano, e nenhum cerca esse prazo.",
    missingQuote: "Sem dado: o contrato não tinha taxa de ajuste nesse dia.",
  },
  tesouro: {
    name: "Tesouro Direto",
    closing: (day) => `Tesouro Direto: taxas de venda dos títulos públicos em ${dateLabel(day)}.`,
    forwardNote: " Apenas pontos sem juros semestrais.",
    missingTerm: "Sem dado: faltam títulos sem juros semestrais antes e depois desse prazo.",
    missingQuote: "Sem dado: o título não tinha cotação nesse dia.",
  },
};
