"use client";

import { createContext, useContext, useState, type KeyboardEvent, type ReactNode } from "react";
import { changeDayField, dayAddress, dayFieldFor, neighbouringDay, shownDay, type DayField, type DaySelection } from "../domain/rate-page-query";
import { RateText } from "./rate-text";
import { useNavigationPending, useUrlField } from "./url-controls";

const INVALID_DATE = "Informe uma data válida no formato dia/mês/ano.";

type DayStateValue = {
  selection: DaySelection;
  dayField: DayField;
  message: string;
  type: (text: string) => void;
  readTyped: () => void;
  goTo: (day: string) => void;
  /** Move one published day from the last requested one, so that quick clicks add up. */
  move: (step: -1 | 1) => void;
};

const DayContext = createContext<DayStateValue | null>(null);

function useDayState(): DayStateValue {
  const state = useContext(DayContext);
  if (!state) throw new Error("The day controls must be inside DayState.");
  return state;
}

/** The days of a source that has none. Its page draws no day control, and only this state keeps its place, so that the control in use is not made again. */
const NO_DAYS: DaySelection = { hasData: false, requested: "", first: "", last: "", nearby: [] };

function isSameDay(one: DaySelection, other: DaySelection): boolean {
  return one.requested === other.requested && shownDay(one) === shownDay(other);
}

/** Shares the typed date between the day control and its message, which the pages place in different spots. */
export function DayState({
  selection: knownDays,
  notice,
  children,
}: {
  /** Null when nothing was published. The page then leaves the day control out. */
  selection: DaySelection | null;
  /** Why another day is on screen, or an empty text. */
  notice: string;
  children: ReactNode;
}) {
  const selection = knownDays ?? NO_DAYS;
  const update = useUrlField();
  const isPending = useNavigationPending();
  const [dayField, setDayField] = useState(() => dayFieldFor(shownDay(selection)));
  const [seen, setSeen] = useState({ selection, isPending });

  // The field follows the page only when every navigation has ended. That includes one that ends on the day it started from, as the back button may do.
  const hasNewDay = !isPending && !isSameDay(seen.selection, selection);
  if (seen.isPending !== isPending || hasNewDay) {
    setSeen({ selection: isPending ? seen.selection : selection, isPending });
    if (!isPending) setDayField(changeDayField(dayField, { type: "arrived", selection, isAnotherDay: hasNewDay }).field);
  }

  function ask(day: string) {
    update("day", (requested) => dayAddress(day, requested, selection.last));
  }
  function goTo(day: string) {
    setDayField(changeDayField(dayField, { type: "asked", day }).field);
    ask(day);
  }
  function move(step: -1 | 1) {
    update("day", (requested) => {
      const day = neighbouringDay(selection, requested, step);
      if (day === null) return null;
      setDayField(changeDayField(dayField, { type: "asked", day }).field);
      return dayAddress(day, requested, selection.last);
    });
  }
  function type(text: string) {
    setDayField(changeDayField(dayField, { type: "typed", text }).field);
  }
  function readTyped() {
    const { field, askedDay } = changeDayField(dayField, { type: "left", selection });
    setDayField(field);
    if (askedDay !== null) ask(askedDay);
  }

  const message = dayField.isInvalid ? INVALID_DATE : notice;
  return <DayContext.Provider value={{ selection, dayField, message, type, readTyped, goTo, move }}>{children}</DayContext.Provider>;
}

/** One arrow. At either end of the published days it stays in place and is announced as unavailable. */
function DayArrow({ step, name, children }: { step: -1 | 1; name: string; children: string }) {
  const { selection, move } = useDayState();
  const isAtEnd = neighbouringDay(selection, { day: selection.requested }, step) === selection.requested;
  return (
    <button type="button" aria-label={name} aria-disabled={isAtEnd || undefined} onClick={() => move(step)}>
      {children}
    </button>
  );
}

/** Arrows, date field and "Último dia". Every published day comes from the selection the server resolved. */
export function DayControl({
  fieldName,
  placeholder,
  id = "day",
}: {
  /** Names the date field for a screen reader, for example "Dia da curva". */
  fieldName: string;
  placeholder?: string;
  /** The id of the date field. A page that has the control in two places, of which one is hidden, gives the second another one. */
  id?: string;
}) {
  const { selection, dayField, type, readTyped, goTo } = useDayState();
  function readOnEnter(event: KeyboardEvent<HTMLInputElement>) {
    if (event.key === "Enter") readTyped();
  }
  return (
    <div className="control">
      <span>Dia</span>
      <DayArrow step={-1} name="Dia anterior">
        ←
      </DayArrow>
      <input
        id={id}
        type="text"
        inputMode="numeric"
        autoComplete="off"
        placeholder={placeholder}
        aria-label={fieldName}
        aria-describedby="notice"
        aria-invalid={dayField.isInvalid}
        value={dayField.text}
        onChange={(event) => type(event.target.value)}
        onKeyDown={readOnEnter}
        onBlur={readTyped}
      />
      <DayArrow step={1} name="Dia seguinte">
        →
      </DayArrow>
      <button type="button" id={id === "day" ? "last" : `${id}-last`} onClick={() => goTo(selection.last)}>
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
