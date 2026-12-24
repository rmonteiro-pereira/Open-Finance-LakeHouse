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
/**
 * The space between words that Manrope itself has, for the interest rate pages, whose approved design uses it.
 * With the same file and the same preload and fallback options as above, the build names one font file for both, so it is downloaded once.
 */
const manropeSpace = localFont({
  src: "./fonts/Manrope.woff2",
  weight: "400 800",
  display: "swap",
  adjustFontFallback: "Arial",
  declarations: [{ prop: "unicode-range", value: "U+0020, U+00A0" }],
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

/** The name of a font alone. Its size-adjusted fallback has every letter, so it must not come before another font. */
function fontName(fontFamily: string): string {
  return fontFamily.split(",")[0];
}

const FONT_NAMES = { "--font-manrope-primary": fontName(manrope.style.fontFamily), "--font-manrope-space": fontName(manropeSpace.style.fontFamily) } as CSSProperties;

/** Apply the shared fonts and saved theme to every Cruzeiro page. */
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR" className={`${manrope.variable} ${geistMono.variable}`} style={FONT_NAMES} suppressHydrationWarning>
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
