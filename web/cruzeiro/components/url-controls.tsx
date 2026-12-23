"use client";

import { usePathname, useRouter } from "next/navigation";
import { createContext, useContext, type ReactNode } from "react";
import { queryHref, type Query } from "../domain/query";
import { Tabs } from "@base-ui/react/tabs";
import { Choice } from "./choice";

const UrlContext = createContext<Query>({});
const periodNames: Record<string, string> = {
  "6M": "Últimos 6 meses",
  "1A": "Último ano",
  "2A": "Últimos 2 anos",
  Tudo: "Todo o histórico",
};
/** Share canonical server-parsed URL values with every interactive control. */
export function UrlState({ query, children }: { query: Query; children: ReactNode }) {
  return <UrlContext.Provider value={query}>{children}</UrlContext.Provider>;
}
/** Update one validated public URL field while preserving supported selections. */
export function useUrlField() {
  const router = useRouter();
  const pathname = usePathname();
  const query = useContext(UrlContext);
  return (field: string, value: string) => {
    const updates: Record<string, string> = { [field]: value };
    if (!["page", "tab", "period", "comparison", "second", "selected", "marked", "columns", "highlight"].includes(field)) updates.page = "";
    router.push(queryHref(pathname, query, updates), { scroll: false });
  };
}
/** Select a filter directly in the URL. */
export function UrlChoice(props: { field: string; label: string; value: string; options: [string, string][] }) {
  const update = useUrlField();
  return <Choice {...props} onChange={(value) => update(props.field, value)} />;
}
/** One option of a row of buttons: address value, visible text and, for a short text, the name a screen reader says. */
export type UrlOption = readonly [value: string, text: string, spokenName?: string];
/** Select one option in the URL from a row of buttons that are all visible. */
export function UrlOptions({ field, label, value, options, id }: { field: string; label: string; value: string; options: readonly UrlOption[]; id?: string }) {
  const update = useUrlField();
  function choose(next: string) {
    if (next !== value) update(field, next);
  }
  return (
    <div className="options" id={id} role="group" aria-label={label}>
      {options.map(([key, text, spokenName]) => (
        <button type="button" key={key} aria-pressed={key === value} aria-label={spokenName} onClick={() => choose(key)}>
          {text}
        </button>
      ))}
    </div>
  );
}
/** Calendar periods remain shareable and survive tab changes. */
export function PeriodControl({ value }: { value: string }) {
  const update = useUrlField();
  return (
    <div className="periods" aria-label="Período">
      {["Tudo", "2A", "1A", "6M"].map((period) => (
        <span
          role="button"
          tabIndex={0}
          data-period={period}
          aria-label={periodNames[period]}
          title={periodNames[period]}
          data-on={value === period ? "" : undefined}
          key={period}
          onKeyDown={(event) => {
            if (["Enter", " "].includes(event.key)) update("period", period);
          }}
          onClick={() => update("period", period)}
        >
          {period}
        </span>
      ))}
    </div>
  );
}
/** Four URL-backed sections for a series. */
export function SeriesTabs({ value }: { value: string }) {
  const update = useUrlField();
  return (
    <TabNavigation
      value={value}
      options={[
        ["historico", "Histórico"],
        ["indicadores", "Indicadores"],
        ["mes-a-mes", "Mês a mês"],
        ["qualidade-e-origem", "Qualidade e origem"],
      ]}
      onChange={(next) => update("tab", next)}
    />
  );
}

/** Accessible tabs keep selection synchronized with a shareable URL. */
function TabNavigation({ value, options, onChange }: { value: string; options: [string, string][]; onChange: (value: string) => void }) {
  return (
    <Tabs.Root value={value} onValueChange={(next) => onChange(String(next))} render={<Tabs.List className="tabs" aria-label="Seções da série" />}>
      {options.map(([key, label]) => (
        <Tabs.Tab key={key} value={key} nativeButton={false} render={<span data-tab={label} data-on={value === key ? "" : undefined} />}>
          {label}
        </Tabs.Tab>
      ))}
    </Tabs.Root>
  );
}
