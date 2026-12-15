import Link from "next/link";
import type { DisplaySeries } from "../domain/series";
import { ConnectApi } from "./connect-api";
import { ConnectMcp } from "./connect-mcp";

/** Public connection instructions use the configured site origin and pinned data. */
export function Connect({ tab, series, snapshotId }: { tab: string; series: DisplaySeries[]; snapshotId: string }) {
  const origin = process.env.CRUZEIRO_PUBLIC_ORIGIN ? new URL(process.env.CRUZEIRO_PUBLIC_ORIGIN).origin : "";
  const item = series.find((entry) => entry.key === "selic");
  const latest = item?.points.at(-1);
  const query = new URLSearchParams({ from: latest?.[0] ?? "", to: latest?.[0] ?? "", limit: "10000", format: "json" });
  const example = `curl "${origin || "endereço ainda não configurado"}/api/v1/series/selic/observations?${query}" \\\n  -H "Authorization: Bearer SUA_CHAVE"`;
  const response = JSON.stringify({ snapshot_id: snapshotId, observations: latest ? [{ date: latest[0], value: latest[1] }] : [], next_cursor: null }, null, 2);
  const current = tab === "mcp" ? "mcp" : "api";
  return (
    <div className="account col connection-screen" data-account={current}>
      <nav className="tabs account-tabs" aria-label="Conta e conexão">
        {["api", "mcp"].map((name) => (
          <Link key={name} href={`/conectar?tab=${name}`} aria-current={current === name ? "page" : undefined} data-on={current === name ? "" : undefined}>
            {name.toUpperCase()}
          </Link>
        ))}
      </nav>
      {current === "mcp" ? <ConnectMcp origin={origin} /> : <ConnectApi origin={origin} example={example} response={response} />}
    </div>
  );
}
