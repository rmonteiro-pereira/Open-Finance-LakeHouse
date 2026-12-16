import { Suspense } from "react";
import { getPublicSnapshot } from "../../server/snapshot";
import { prepareSeries } from "../domain/series";
import { dateLabel } from "../domain/numbers";
import { watchlistCompanies } from "../domain/stock-companies";
import { stockPath } from "../domain/stock-path";
import { Shell } from "../components/shell";
import Loading from "./loading";
import type { Metadata } from "next";
import "./globals.css";
import { APPLY_SAVED_THEME_SCRIPT } from "./theme-script";

/** Page metadata for the Cruzeiro site. */
export const metadata: Metadata = {
  title: "Cruzeiro",
  description: "Séries do mercado e da economia brasileira, coletadas e verificadas todo dia.",
};

/** Apply the shared fonts and saved theme to every Cruzeiro page. */
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: APPLY_SAVED_THEME_SCRIPT }} />
      </head>
      <body>
        <a className="skip-link" href="#conteudo">
          Ir para o conteúdo
        </a>
        <Suspense
          fallback={
            <div className="content">
              <Loading />
            </div>
          }
        >
          <SiteShell>{children}</SiteShell>
        </Suspense>
      </body>
    </html>
  );
}

async function SiteShell({ children }: { children: React.ReactNode }) {
  const snapshot = await getPublicSnapshot().catch(() => null);
  // The search lists the fixed watchlist, so the layout never reads price data.
  const stockItems = watchlistCompanies().map(({ code, name }) => ({ key: `acao_${code}`, label: name, code, sourceLabel: "Ação", href: stockPath(code) }));
  if (!snapshot) return <Shell items={stockItems}>{children}</Shell>;
  const series = prepareSeries(snapshot);
  const items = series.map(({ key, label, code, sourceLabel }) => ({ key, label, code, sourceLabel }));
  const latest = series.find((item) => item.key === "selic_meta")?.last_date;
  return (
    <Shell items={[...items, ...stockItems]} latest={dateLabel(latest)}>
      {children}
    </Shell>
  );
}
