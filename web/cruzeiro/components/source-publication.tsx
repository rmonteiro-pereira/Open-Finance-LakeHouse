import type { DisplaySeries } from "../domain/series";
import { dateLabel } from "../domain/numbers";
import { monthText } from "./chart-rendering";
import { StateBadge } from "./series-facts";

/** Source publication dates and states computed from the visible catalog. */
export function SourcePublication({ series, publication }: { series: DisplaySeries[]; publication: string }) {
  const published = series.filter((item) => item.layer !== "ouro");
  const sources = [...new Set(published.map((item) => item.sourceLabel))];
  return (
    <div className="card">
      <div className="card-head source-heading">
        <h6>Publicação por fonte</h6>
        <a className="more" href="/series">
          Ver de onde vêm os dados
        </a>
        <span className="meta">
          {published.length} séries em {sources.length} fontes · publicado em {publication}
        </span>
      </div>
      <div className="tw">
        <table className="grid">
          <thead>
            <tr>
              <th>Fonte</th>
              <th>Séries</th>
              <th>Dado mais recente</th>
              <th>Estado</th>
            </tr>
          </thead>
          <tbody>
            {sources.map((source) => {
              const items = published.filter((item) => item.sourceLabel === source);
              const latest = items.reduce((last, item) => ((item.last_date ?? "") > (last.last_date ?? "") ? item : last));
              let observation = dateLabel(latest.last_date);
              if (["monthly", "weekly"].includes(latest.frequency)) observation = monthText(latest.last_date ?? "");
              if (latest.frequency === "annual") observation = latest.last_date?.slice(0, 4) ?? "sem data";
              observation = observation.replace(/\/(\d{2})(\d{2})$/, "/$2");
              return (
                <tr key={source}>
                  <td>{source}</td>
                  <td>{items.length}</td>
                  <td>{observation}</td>
                  <td>
                    <StateBadge ok={items.every((item) => item.onTime)} />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
