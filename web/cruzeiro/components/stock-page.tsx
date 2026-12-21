import Link from "next/link";
import { dateLabel, number } from "../domain/numbers";
import { stockKey } from "../domain/stock-series";
import { yearExtremes } from "../domain/stock-figures";
import type { DailyPrice, StockCompany } from "../domain/stock-types";
import { StockChartCard } from "./stock-chart-card";
import { StockHeader } from "./stock-header";
import { FollowButton } from "./member-controls";

function Extreme({ label, value, date }: { label: string; value: number; date: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        R$ {number(value)} <small>{dateLabel(date)}</small>
      </dd>
    </div>
  );
}

/** One stock: header, chart card, twelve-month extremes and the way back to the list. The default view is six months by day. */
export function StockPage({ company, companies, history }: { company: StockCompany; companies: StockCompany[]; history: DailyPrice[] }) {
  const extremes = yearExtremes(history);
  return (
    <div className="stock-screen">
      <StockHeader company={company} companies={companies} last={history[history.length - 1]} />
      <StockChartCard name={company.name} code={company.code} history={history} />
      <dl className="stock-readout">
        <Extreme label="Máxima em 12 meses" value={extremes.high.value} date={extremes.high.date} />
        <Extreme label="Mínima em 12 meses" value={extremes.low.value} date={extremes.low.date} />
      </dl>
      <div className="acts stock-actions">
        <FollowButton seriesKey={stockKey(company.code)} noun="ação" />
        <Link prefetch={false} className="btn" href={`/comparar?selected=${stockKey(company.code)},usd_brl,ipca`}>
          Comparar
        </Link>
        <Link prefetch={false} href="/acoes">Todas as ações</Link>
      </div>
    </div>
  );
}
