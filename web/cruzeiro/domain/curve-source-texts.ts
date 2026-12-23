import { dateLabel } from "./numbers";
import type { CurveSource } from "./rate-curve-rows";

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

/** What the page says differently about each source. */
export const SOURCE_TEXTS: Record<CurveSource, SourceTexts> = {
  tesouro: {
    name: "Tesouro Direto",
    closing: (day) => `Tesouro Direto: taxas de venda dos títulos públicos em ${dateLabel(day)}.`,
    forwardNote: " Apenas pontos sem juros semestrais.",
    missingTerm: "Sem dado: faltam títulos sem juros semestrais antes e depois desse prazo.",
    missingQuote: "Sem dado: o título não tinha cotação nesse dia.",
  },
};
