"use client";

import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { createContext, useContext, useEffect, type ReactNode } from "react";
import { queryHref, type ParsedQuery } from "../domain/query";
import { Choice, TabNavigation } from "./primitives";

const UrlContext = createContext<ParsedQuery>({});
/** Share canonical server-parsed URL values with every interactive control. */
export function UrlState({ query, children }: { query: ParsedQuery; children: ReactNode }) {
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

/** Keep the compact catalog page size shareable after the viewport is known. */
export function CatalogViewport() {
  const router = useRouter();
  const search = useSearchParams();
  useEffect(() => {
    if (search.has("size") || !window.matchMedia("(max-width: 1100px)").matches) return;
    const next = new URLSearchParams(search.toString());
    next.set("size", "5");
    router.replace(`/series?${next}`, { scroll: false });
  }, [router, search]);
  return null;
}
