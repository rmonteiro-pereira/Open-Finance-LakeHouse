"use client";

import { usePathname, useRouter } from "next/navigation";
import { createContext, useCallback, useContext, useLayoutEffect, useMemo, useState, useTransition, type ReactNode } from "react";
import { queryHref, type ParsedQuery, type Query } from "../domain/query";
import type { RatePageQuery } from "../domain/rate-page-query";
import { trackRequestedQuery, type RequestedQuery } from "../domain/requested-query";
import { Tabs } from "@base-ui/react/tabs";
import { Choice } from "./choice";

/** The query the controls build on, and how they start a navigation so that its end can be noticed. */
export const UrlContext = createContext<{ requested: RequestedQuery; startNavigation: (navigate: () => void, asked: Query) => void } | null>(null);
/** The last query asked for while the server answers it, and null when no navigation is waiting. */
export const AskedQuery = createContext<Query | null>(null);
const NavigationPending = createContext(false);
const periodNames: Record<string, string> = {
  "6M": "Últimos 6 meses",
  "1A": "Último ano",
  "2A": "Últimos 2 anos",
  Tudo: "Todo o histórico",
};
/** Share canonical server-parsed URL values with every interactive control. */
export function UrlState({ query, children }: { query: ParsedQuery | RatePageQuery; children: ReactNode }) {
  const [requested] = useState(() => trackRequestedQuery(query));
  const [asked, setAsked] = useState<Query | null>(null);
  const [isPending, startTransition] = useTransition();
  const startNavigation = useCallback((navigate: () => void, query: Query) => {
    setAsked(query);
    startTransition(navigate);
  }, []);
  const value = useMemo(() => ({ requested, startNavigation }), [requested, startNavigation]);
  // The query on screen counts only once every navigation has ended, because an earlier answer can arrive while a later one is pending.
  // The end is noticed by itself too: a navigation may finish on the query it started from. The back button changes the query with nothing pending.
  useLayoutEffect(() => {
    if (!isPending) requested.settle(query);
  }, [isPending, query, requested]);
  return (
    <UrlContext.Provider value={value}>
      <NavigationPending.Provider value={isPending}>
        <AskedQuery.Provider value={isPending ? asked : null}>{children}</AskedQuery.Provider>
      </NavigationPending.Provider>
    </UrlContext.Provider>
  );
}
/** Whether a change made by the controls of this page is still waiting for the server. */
export function useNavigationPending(): boolean {
  return useContext(NavigationPending);
}
/** A new field value, or how to work it out from the last requested query. Null asks for nothing. */
type FieldChange = string | ((requested: Query) => string | null);
/** Update one validated public URL field while preserving supported selections, including those still waiting for the server. `cleared` names the fields that make no sense after the change. */
export function useUrlField() {
  const router = useRouter();
  const pathname = usePathname();
  const state = useContext(UrlContext);
  return (field: string, change: FieldChange, cleared: readonly string[] = []) => {
    const requested = state?.requested ?? trackRequestedQuery({});
    const value = typeof change === "string" ? change : change(requested.current());
    if (value === null) return;
    const updates: Record<string, string> = { ...Object.fromEntries(cleared.map((name) => [name, ""])), [field]: value };
    if (!["page", "tab", "period", "comparison", "second", "selected", "marked", "columns", "highlight"].includes(field)) updates.page = "";
    const asked = requested.request(updates);
    const href = queryHref(pathname, asked, {});
    const navigate = () => router.push(href, { scroll: false });
    if (state) state.startNavigation(navigate, asked);
    else navigate();
  };
}
/** Select a filter directly in the URL. */
export function UrlChoice(props: { field: string; label: string; value: string; options: [string, string][] }) {
  const update = useUrlField();
  return <Choice {...props} onChange={(value) => update(props.field, value)} />;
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
