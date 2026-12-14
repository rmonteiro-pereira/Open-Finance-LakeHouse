"use client";

import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { useEffect } from "react";
import { Choice, TabNavigation } from "./primitives";

/** Update one public URL field while preserving unrelated selections. */
export function useUrlField() {
  const router = useRouter();
  const pathname = usePathname();
  const search = useSearchParams();
  return (field: string, value: string) => {
    const params = new URLSearchParams(search.toString());
    if (value) params.set(field, value);
    else params.delete(field);
    if (!["page", "tab", "period", "comparison", "second", "selected", "marked", "columns"].includes(field)) params.delete("page");
    router.push(`${pathname}?${params}`, { scroll: false });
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
