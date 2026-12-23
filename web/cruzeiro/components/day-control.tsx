"use client";

import { createContext, useContext, useState, type KeyboardEvent, type ReactNode } from "react";
import { dateLabel } from "../domain/numbers";
import { readTypedDay, type DaySelection } from "../domain/rate-page-query";
import { RateText } from "./rate-text";
import { useUrlField } from "./url-controls";

const INVALID_DATE = "Informe uma data válida no formato dia/mês/ano.";

type DayStateValue = {
  selection: DaySelection;
  text: string;
  message: string;
  isInvalid: boolean;
  type: (text: string) => void;
  commit: () => void;
  /** Go to a published day. The last one leaves the address without a day, so a shared link keeps following new publications. */
  goTo: (day: string) => void;
};

const DayContext = createContext<DayStateValue | null>(null);

function useDayState(): DayStateValue {
  const state = useContext(DayContext);
  if (!state) throw new Error("The day controls must be inside DayState.");
  return state;
}

/** Shares the typed date between the day control and its message, which the pages place in different spots. */
export function DayState({
  selection,
  notice,
  children,
}: {
  selection: DaySelection;
  /** Why another day is on screen, or an empty text. */
  notice: string;
  children: ReactNode;
}) {
  const update = useUrlField();
  const [shown, setShown] = useState(selection);
  const [text, setText] = useState(dateLabel(selection.day));
  const [hasUnreadText, setHasUnreadText] = useState(false);
  const [isInvalid, setIsInvalid] = useState(false);

  function showDay(day: string) {
    setText(dateLabel(day));
    setHasUnreadText(false);
    setIsInvalid(false);
  }
  // A new day arrives with the address, also through the browser's back button.
  if (shown.day !== selection.day || shown.requested !== selection.requested) {
    setShown(selection);
    showDay(selection.day);
  }
  function goTo(day: string) {
    showDay(day);
    if (day !== selection.requested) update("day", day === selection.last ? "" : day);
  }
  function type(next: string) {
    setText(next);
    setHasUnreadText(true);
  }
  function commit() {
    // Leaving the field after Enter must not ask for the same day twice.
    if (!hasUnreadText) return;
    setHasUnreadText(false);
    const typed = readTypedDay(text, selection);
    setIsInvalid(typed.kind === "invalid");
    if (typed.kind === "unchanged") showDay(selection.day);
    if (typed.kind === "move") goTo(typed.day);
  }

  const message = isInvalid ? INVALID_DATE : notice;
  return <DayContext.Provider value={{ selection, text, message, isInvalid, type, commit, goTo }}>{children}</DayContext.Provider>;
}

/** Arrows, date field and "Último dia". Every published day comes from the selection the server resolved. */
export function DayControl({
  fieldName,
  placeholder,
}: {
  /** Names the date field for a screen reader, for example "Dia da curva". */
  fieldName: string;
  placeholder?: string;
}) {
  const { selection, text, isInvalid, type, commit, goTo } = useDayState();
  function commitOnEnter(event: KeyboardEvent<HTMLInputElement>) {
    if (event.key === "Enter") commit();
  }
  return (
    <div className="control">
      <span>Dia</span>
      <button type="button" aria-label="Dia anterior" onClick={() => goTo(selection.previous)}>
        ←
      </button>
      <input
        id="day"
        type="text"
        inputMode="numeric"
        autoComplete="off"
        placeholder={placeholder}
        aria-label={fieldName}
        aria-describedby="notice"
        aria-invalid={isInvalid}
        value={text}
        onChange={(event) => type(event.target.value)}
        onKeyDown={commitOnEnter}
        onBlur={commit}
      />
      <button type="button" aria-label="Dia seguinte" onClick={() => goTo(selection.next)}>
        →
      </button>
      <button type="button" id="last" onClick={() => goTo(selection.last)}>
        Último dia
      </button>
    </div>
  );
}

/** The message about the chosen day: a closed day or a date that does not exist. Takes no space while empty. */
export function DayNotice() {
  const { message } = useDayState();
  return (
    <p className="meta" id="notice" role="status">
      {message && <RateText>{message}</RateText>}
    </p>
  );
}

/** Takes the place of the results on a day before the first published one. */
export function EmptyDay({ reason }: { reason: string }) {
  const { selection, goTo } = useDayState();
  return (
    <div id="empty">
      <p>
        <RateText>{reason}</RateText>
      </p>
      <button type="button" onClick={() => goTo(selection.first)}>
        Ir para o primeiro dia
      </button>
    </div>
  );
}
