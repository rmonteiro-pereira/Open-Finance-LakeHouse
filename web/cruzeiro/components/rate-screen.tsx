import Link from "next/link";
import type { ReactNode } from "react";
import { RateText } from "./rate-text";

export type RatePage = "curva" | "copom" | "titulos";

const RATE_PAGES: { page: RatePage; label: string; href: string }[] = [
  { page: "curva", label: "Curva de juros", href: "/renda-fixa" },
  { page: "copom", label: "Copom", href: "/renda-fixa/copom" },
  { page: "titulos", label: "Títulos", href: "/renda-fixa/titulos" },
];

/** The class that carries the styles of one page only. */
const PAGE_CLASSES: Record<RatePage, string> = {
  curva: "curve-screen curve-page",
  copom: "curve-screen copom-screen",
  titulos: "curve-screen titles-screen",
};

/** Links between the three interest rate pages, with the open one marked. */
function RateTabs({ current }: { current: RatePage }) {
  return (
    <nav className="tabs" aria-label="Seções de renda fixa">
      {RATE_PAGES.map(({ page, label, href }) => (
        <Link prefetch={false} key={page} href={href} aria-current={page === current ? "page" : undefined}>
          {label}
        </Link>
      ))}
    </nav>
  );
}

/** Frame of the three interest rate pages: title, date line, tabs and opening sentence. Their styles apply only inside it. */
export function RateScreen({
  current,
  closing,
  reading,
  loadingMessage,
  source,
  wordsMayBreak,
  children,
}: {
  current: RatePage;
  /** The line under the title: what the rates are and which day they belong to. */
  closing: ReactNode;
  /** The opening sentence with the page's main finding. */
  reading: ReactNode;
  /** Announced while the page waits for its data. Absent on a loaded page. */
  loadingMessage?: string;
  /** Where the rates come from, on a page with more than one source. The footer credits it. */
  source?: string;
  /** The approved screen of this state lets dates and "pontos-base" split across two lines. */
  wordsMayBreak?: boolean;
  children: ReactNode;
}) {
  return (
    <div className={PAGE_CLASSES[current]} data-source={source} aria-busy={loadingMessage !== undefined}>
      <div>
        <h1>Renda fixa</h1>
        <p className="meta" id="closing">
          <RateText wordsMayBreak={wordsMayBreak}>{closing}</RateText>
        </p>
      </div>
      <RateTabs current={current} />
      <p className="reading" aria-live="polite">
        <RateText wordsMayBreak={wordsMayBreak}>{reading}</RateText>
      </p>
      {children}
      {loadingMessage && (
        <span className="loading-status" role="status">
          {loadingMessage}
        </span>
      )}
    </div>
  );
}
