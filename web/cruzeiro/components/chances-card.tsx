import type { ReactNode } from "react";
import { meetingName, type CopomMeeting } from "../domain/copom-day";
import { chanceText, type ChanceCard } from "../domain/decision-chances";
import { shortDateLabel } from "../domain/numbers";
import { ChanceBar } from "./chart";
import { RateText } from "./rate-text";

const EXPLANATION =
  "Opção de Copom: contrato ligado à mudança da Selic. Preço de referência: valor publicado pela B3, lido como chance aproximada em %. " +
  "A soma pode diferir de 100%; os preços podem não seguir a ordem das decisões.";
const KEY = "Barra e valor em negrito: dia escolhido. Traço e valor ao lado: comparação. Decisões em pontos percentuais.";

/** The tick that stands for the earlier day on each bar. */
export function ChanceKeySample() {
  return <span className="chance-key" aria-hidden="true" />;
}

/** The title and the texts above the chances, which are the same while the page loads. */
export function ChancesFrame({ notes = [], children }: { notes?: ReactNode[]; children: ReactNode }) {
  return (
    <section className="card">
      <h2>Chance de cada decisão</h2>
      {notes.map((note, index) => (
        <p className="meta" key={index}>
          {note}
        </p>
      ))}
      <div className="chance-cards">{children}</div>
    </section>
  );
}
export const CHANCE_NOTES: [string, string] = [EXPLANATION, KEY];

function MeetingChances({ card, day, earlierDay }: { card: ChanceCard; day: string; earlierDay?: string }) {
  const name = meetingName(card.meeting);
  const titleId = `chances-${card.meeting.key.replace("/", "-")}`;
  return (
    <section className="chance-card">
      <h3 id={titleId}>
        <RateText>{name}</RateText>
      </h3>
      <table aria-labelledby={titleId}>
        <thead>
          <tr>
            <th scope="col">Decisão</th>
            <th scope="col">
              <RateText>{shortDateLabel(day)}</RateText>
            </th>
            <th scope="col">
              <RateText>{earlierDay ? shortDateLabel(earlierDay) : "Antes"}</RateText>
            </th>
          </tr>
        </thead>
        <tbody>
          {card.rows.map((row) => (
            <tr key={row.name}>
              <td role="rowheader">
                {row.name}
                <ChanceBar chance={row.chance} earlier={row.earlier} />
              </td>
              <td>
                <b>{chanceText(row.chance)}</b>
              </td>
              <td>{chanceText(row.earlier)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="meta">
        <RateText>{card.trade}</RateText>
      </p>
      <p className="meta">
        <RateText>{`Comparação: ${card.earlierTrade}`}</RateText>
      </p>
    </section>
  );
}

type ChancesCardProps = {
  /** Why no meeting has a chance on the day, or null. */
  missingReason: string | null;
  meetings: CopomMeeting[];
  cards: ChanceCard[];
  day: string;
  earlierDay?: string;
};

/** The chance of each decision at the next three meetings, on the chosen day and on an earlier one. */
export function ChancesCard({ missingReason, meetings, cards, day, earlierDay }: ChancesCardProps) {
  if (missingReason) {
    return (
      <ChancesFrame>
        <section className="chance-card">
          <p>{missingReason}</p>
          <p>
            <RateText>{`Reuniões: ${meetings.map(meetingName).join(", ")}.`}</RateText>
          </p>
        </section>
      </ChancesFrame>
    );
  }
  const key = (
    <>
      <ChanceKeySample />
      {` ${KEY}`}
    </>
  );
  return (
    <ChancesFrame notes={[EXPLANATION, key]}>
      {cards.map((card) => (
        <MeetingChances key={card.meeting.key} card={card} day={day} earlierDay={earlierDay} />
      ))}
    </ChancesFrame>
  );
}
