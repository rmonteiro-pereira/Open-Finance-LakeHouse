import { Suspense, type CSSProperties } from "react";
import localFont from "next/font/local";
import { getCatalogIndex } from "../../server/snapshot";
import { indexSeries, latestSelicDate } from "../domain/series";
import { dateLabel } from "../domain/numbers";
import { watchlistCompanies } from "../domain/stock-companies";
import { stockPath } from "../domain/stock-path";
import { Shell } from "../components/shell";
import { SessionProvider } from "../components/use-session";
import Loading from "./loading";
import type { Metadata } from "next";
import "./globals.css";
import { APPLY_SAVED_THEME_SCRIPT } from "./theme-script";

const manrope = localFont({
  src: "./fonts/Manrope.woff2",
  variable: "--font-manrope",
  weight: "400 800",
  display: "swap",
  adjustFontFallback: "Arial",
  // Keep normal and nonbreaking spaces on the system font, as in the reference layout.
  declarations: [{ prop: "unicode-range", value: "U+0000-001F, U+0021-009F, U+00A1-10FFFF" }],
});
const geistMono = localFont({
  src: "./fonts/GeistMono.woff2",
  variable: "--font-geist-mono",
  weight: "400 600",
  display: "swap",
  preload: false,
  adjustFontFallback: false,
});

/** Page metadata for the Cruzeiro site. */
const SITE_DESCRIPTION = "Séries do mercado e da economia brasileira, coletadas e verificadas todo dia.";
// Link previews (LinkedIn, WhatsApp, X) read the Open Graph and Twitter fields; without them a shared link shows a bare card.
export const metadata: Metadata = {
  title: "Cruzeiro",
  description: SITE_DESCRIPTION,
  openGraph: { type: "website", locale: "pt_BR", siteName: "Cruzeiro", title: "Cruzeiro", description: SITE_DESCRIPTION },
  twitter: { card: "summary", title: "Cruzeiro", description: SITE_DESCRIPTION },
};

/** Apply the shared fonts and saved theme to every Cruzeiro page. */
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR" className={`${manrope.variable} ${geistMono.variable}`} style={{ "--font-manrope-primary": manrope.style.fontFamily.split(",")[0] } as CSSProperties} suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: APPLY_SAVED_THEME_SCRIPT }} />
      </head>
      <body>
        <a className="skip-link" href="#conteudo">
          Ir para o conteúdo
        </a>
        <SessionProvider>
          <Suspense
            fallback={
              <div className="content">
                <Loading />
              </div>
            }
          >
            <SiteShell>{children}</SiteShell>
          </Suspense>
        </SessionProvider>
      </body>
    </html>
  );
}

async function SiteShell({ children }: { children: React.ReactNode }) {
  const index = await getCatalogIndex().catch(() => null);
  // The search lists the fixed watchlist, so the layout never reads price data.
  const stockItems = watchlistCompanies().map(({ code, name }) => ({ key: `acao_${code}`, label: name, code, sourceLabel: "Ação", href: stockPath(code) }));
  if (!index) return <Shell items={stockItems}>{children}</Shell>;
  // Only the catalog is read here: observations are downloaded by the pages that draw them.
  const entries = indexSeries(index);
  const items = entries.map(({ key, label, code, sourceLabel }) => ({ key, label, code, sourceLabel }));
  const latest = latestSelicDate(index);
  return (
    <Shell items={[...items, ...stockItems]} latest={dateLabel(latest)}>
      {children}
    </Shell>
  );
}
