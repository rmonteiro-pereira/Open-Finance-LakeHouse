import type { ReactNode } from "react";
import { getCopomDecisionsAt } from "../../server/copom-decisions";
import { getTreasuryDayAt, getTreasuryReleaseAt, getUnquotedBondsAt } from "../../server/treasury-prices";
import { selicOnDay, selicLevelSentence, type CopomDecisions } from "../domain/copom-decisions";
import { dateLabel } from "../domain/numbers";
import type { Query } from "../domain/query";
import { closedDayNotice, COMPARISON_DISTANCES, publishedDayBefore, selectDay, shownDay, type DaySelection } from "../domain/rate-page-query";
import { BOND_TYPES, BOND_TYPE_NAMES, type BondType, type TreasuryBond } from "../domain/treasury-bonds";
import { bondsPageQuery, chosenBond, comparedBonds, readBondsChoices, requestedBonds, unreadChosenBond, type BondsChoices } from "../domain/treasury-bonds-query";
import { bondChanges, missingValueReasons, openingSentence } from "../domain/treasury-changes";
import { bondColumns, bondsOfType, type DayBond } from "../domain/treasury-day";
import { AllBonds } from "./all-bonds";
import { BondHistory } from "./bond-history";
import { BondSheet } from "./bond-sheet";
import { BondsMarket } from "./bonds-market";
import { CalculationNotes } from "./calculation-notes";
import { DayControl, DayNotice, DayState, EmptyDay } from "./day-control";
import { RateOptions } from "./rate-options";
import { RateScreen } from "./rate-screen";
import { RateText } from "./rate-text";
import { UrlState } from "./url-controls";

const TYPE_NOTES: Record<BondType, string> = {
  prefixado: "Prefixado: taxa anual fixada na compra.",
  ipca: "IPCA+: inflação medida pelo IPCA mais a taxa anual mostrada.",
  selic: "Selic: acompanha a taxa básica, mais o pequeno adicional anual mostrado.",
  educa: "Educa+: inflação pelo IPCA mais a taxa anual mostrada; paga em parcelas mensais por 5 anos.",
  renda: "Renda+: inflação pelo IPCA mais a taxa anual mostrada; paga em parcelas mensais por 20 anos.",
  igpm: "IGP-M+: inflação pelo IGP-M mais a taxa anual mostrada; paga juros a cada seis meses.",
};

const CALCULATION_NOTES = [
  "Fonte: arquivo do Tesouro Direto. Taxa de compra: o que recebe quem compra hoje e leva até o vencimento. Taxa de venda: usada para quem vende antes do vencimento. Preço de venda: valor de uma unidade na venda antecipada.",
  "As taxas são anuais. Um ponto-base é 0,01 ponto percentual; 100 pontos-base são 1 ponto percentual. Variações usam a taxa de venda e são arredondadas pela regra decimal: metade para cima.",
  "Comparamos apenas títulos do mesmo tipo: uma taxa prefixada e uma taxa acima da inflação medem coisas diferentes. Não preenchemos dias ou títulos sem cotação. Datas sem dado usam o dia anterior disponível, com aviso.",
  "Prazo em anos de 252 dias úteis, até a data de vencimento do arquivo. Dias úteis seguem os feriados nacionais do calendário da curva. No Educa+ e Renda+, o vencimento é a última parcela; não calculamos o início dos pagamentos.",
];

type DayData = {
  /** Null when one of the two days could not be read. */
  read: { bonds: DayBond[]; earlierBonds: DayBond[]; hasUnreadBonds: boolean } | null;
  copom: CopomDecisions;
};

const UNREAD_BONDS_NOTE = "Podem faltar nesta página títulos que o Tesouro vende sem publicar taxa nem preço: não foi possível ler agora as vendas deles.";

function typeNote(type: BondType, copom: CopomDecisions, day: string): string {
  const target = type === "selic" ? ` ${selicLevelSentence(selicOnDay(copom, day))}` : "";
  return `${TYPE_NOTES[type]}${target} Só comparamos taxas do mesmo tipo.`;
}

/** Type, day and comparison, with the notes that explain them. */
function BondsControls({ choices, earlierDay, note, wordsMayBreak }: { choices: BondsChoices; earlierDay?: string; note: string; wordsMayBreak?: boolean }) {
  return (
    <>
      <div className="controls" id="title-controls">
        <div className="control">
          <span>Tipo</span>
          <RateOptions id="types" field="type" label="Tipo" value={choices.type} options={BOND_TYPES.map((type) => [type, BOND_TYPE_NAMES[type]])} />
        </div>
        <DayControl fieldName="Dia dos títulos" placeholder="dd/mm/aaaa" />
        <div className="control" id="compare-control">
          <span>Comparar com</span>
          <RateOptions id="comparisons" field="distance" label="Comparar com" value={choices.distance} options={COMPARISON_DISTANCES} />
          <span id="comparison-date">
            <RateText>{earlierDay ? dateLabel(earlierDay) : "sem dado: antes do primeiro dia"}</RateText>
          </span>
        </div>
      </div>
      <p className="meta" id="type-note">
        <RateText wordsMayBreak={wordsMayBreak}>{note}</RateText>
      </p>
      <DayNotice />
    </>
  );
}

/** The page of a release that carries no quote at all. */
function NoQuotes() {
  return (
    <RateScreen current="titulos" closing="Tesouro Direto: sem dado nesta publicação." reading="As taxas e os preços dos títulos não vieram nesta publicação.">
      {null}
    </RateScreen>
  );
}

type BondsWithoutResultsProps = {
  selection: DaySelection;
  choices: BondsChoices;
  earlierDay?: string;
  copom: CopomDecisions;
  /** The bonds that stay in the address for the next day. A day before the first quote keeps none. */
  requested?: { chosen: TreasuryBond | null; others: TreasuryBond[] };
  closing: string;
  reading: string;
  /** Takes the place of the results on a day before the first quote. A day that could not be read has none. */
  empty?: ReactNode;
};

/** A day that has nothing to show. The controls stay where they are on every other day, so the reader can choose another one and keeps the keyboard focus. */
function BondsWithoutResults({ selection, choices, earlierDay, copom, requested, closing, reading, empty }: BondsWithoutResultsProps) {
  // Only the day before the first quote has an approved screen, and that one keeps no words whole.
  const isEmptyDay = empty !== undefined;
  return (
    <UrlState query={bondsPageQuery(selection, choices, requested?.chosen ?? null, requested?.others ?? [])}>
      <DayState selection={selection} notice="">
        <RateScreen current="titulos" closing={closing} reading={reading} wordsMayBreak={isEmptyDay}>
          <BondsControls choices={choices} earlierDay={earlierDay} note={typeNote(choices.type, copom, shownDay(selection))} wordsMayBreak={isEmptyDay} />
          {empty}
        </RateScreen>
      </DayState>
    </UrlState>
  );
}

/** A day before the first quote. */
function BondsBeforeFirstDay({ selection, choices, copom }: { selection: DaySelection; choices: BondsChoices; copom: CopomDecisions }) {
  const requested = dateLabel(selection.requested);
  const closing = `Tesouro Direto: sem dado em ${requested}.`;
  const reason = `Sem dado em ${requested}. Os dados começam em ${dateLabel(selection.first)}.`;
  return <BondsWithoutResults selection={selection} choices={choices} copom={copom} closing={closing} reading="Escolha um dia com taxas publicadas." empty={<EmptyDay reason={reason} />} />;
}

/** Both days with their bonds. The bonds without quotes come from their histories, so the page can go on without them. */
async function readDay(releasePath: string, day: string, earlierDay: string | undefined): Promise<DayData> {
  const release = await getTreasuryReleaseAt(releasePath);
  const [quoted, unquoted, earlierBonds, copom] = await Promise.all([
    getTreasuryDayAt(releasePath, day),
    getUnquotedBondsAt(releasePath, release.bonds, day),
    earlierDay ? getTreasuryDayAt(releasePath, earlierDay) : [],
    getCopomDecisionsAt(releasePath),
  ]);
  const read = quoted && earlierBonds && { bonds: [...quoted, ...(unquoted ?? [])], earlierBonds, hasUnreadBonds: unquoted === null };
  return { read, copom };
}

/** Every Tesouro Direto bond on one day. The server reads two days and the histories on screen, and sends only what the page shows. */
export async function BondsPage({ releasePath, query }: { releasePath: string; query: Query }) {
  const release = await getTreasuryReleaseAt(releasePath);
  const selection = selectDay(query, release.quoteDays);
  if (!selection) return <NoQuotes />;
  const choices = readBondsChoices(query);
  if (!selection.hasData) return <BondsBeforeFirstDay selection={selection} choices={choices} copom={await getCopomDecisionsAt(releasePath)} />;

  const { day, first, last } = selection;
  const earlierDay = publishedDayBefore(day, Number(choices.distance), release.quoteDays);
  const { read, copom } = await readDay(releasePath, day, earlierDay);
  if (!read) {
    const closing = "Tesouro Direto: não foi possível ler as taxas agora.";
    const reading = "Tente de novo em alguns minutos, ou escolha outro dia ou outra comparação.";
    const requested = requestedBonds(query, choices.type, release.bonds);
    return <BondsWithoutResults selection={selection} choices={choices} earlierDay={earlierDay} copom={copom} requested={requested} closing={closing} reading={reading} />;
  }
  const { bonds, earlierBonds, hasUnreadBonds } = read;
  const shown = bondChanges(bondsOfType(bonds, choices.type), earlierBonds);
  const unreadChosen = hasUnreadBonds ? unreadChosenBond(query, choices.type, release.bonds, day) : null;
  const chosen = unreadChosen ?? chosenBond(query, shown);
  const others = chosen ? comparedBonds(query, chosen, release.bonds) : [];
  const reasons = [missingValueReasons(shown), hasUnreadBonds ? UNREAD_BONDS_NOTE : ""].filter(Boolean).join(" ");
  const sourceRange = `Cotações de ${dateLabel(first)} a ${dateLabel(last)}. Cada comparação mostra o último dia com dado até a data pedida. Sem interpolação ou extrapolação.`;
  return (
    <UrlState query={bondsPageQuery(selection, choices, chosen, others)}>
      <DayState selection={selection} notice={closedDayNotice(selection)}>
        <RateScreen
          current="titulos"
          closing={`Tesouro Direto: taxas e preços dos títulos públicos em ${dateLabel(day)}.`}
          reading={openingSentence(choices.type, shown, choices.distance, hasUnreadBonds)}
        >
          <BondsControls choices={choices} earlierDay={earlierDay} note={typeNote(choices.type, copom, day)} />
          <div id="title-results">
            <BondsMarket bonds={shown} chosenKey={chosen?.key} earlierDay={earlierDay} reasons={reasons} />
            {chosen && <BondSheet bond={chosen} isUnread={unreadChosen !== null} />}
            {chosen?.isQuoted && (
              <BondHistory
                releasePath={releasePath}
                day={day}
                quoteDays={release.quoteDays}
                period={choices.period}
                chosen={chosen}
                others={others}
                sameTypeBonds={shown}
                decisions={copom.decisions}
              />
            )}
            <AllBonds columns={bondColumns(bonds)} count={hasUnreadBonds ? undefined : bonds.length} chosenKey={chosen?.key} />
            <CalculationNotes notes={[...CALCULATION_NOTES, sourceRange]} />
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}
