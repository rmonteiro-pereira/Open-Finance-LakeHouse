import Link from "next/link";
import { Icon } from "./icons";
import { ACCESS_PATH } from "../domain/account-routes";

/** The approved entry search submits directly to the public catalog. */
export function Entry({ count, sources }: { count: number; sources: number }) {
  const starts = [
    ["compare", "Comparar séries", "/comparar"],
    ["source", "Explorar por fonte", "/series"],
    ["download", "Baixar os dados", ACCESS_PATH],
    ["plug", "Conectar sua IA por MCP", "/conectar?tab=mcp"],
  ];
  return (
    <div className="entry">
      <p className="hero-line">Pesquise, compare e baixe os números oficiais da economia brasileira</p>
      <p className="hero-sub">Consulte juros, inflação, câmbio e contas públicas em gráficos abertos. Para baixar os dados ou usar em um programa, peça acesso.</p>
      <form action="/series">
        <label className="search">
          <input name="q" aria-label="Buscar série, fonte ou código" placeholder="Buscar série, fonte ou código" />
          <kbd>/</kbd>
        </label>
      </form>
      <span className="meta" style={{ textAlign: "center" }}>
        Escolha por onde começar
      </span>
      <div className="starts">
        {starts.map(([image, title, target]) => (
          <Link prefetch={false} className="start" href={target} key={target}>
            <Icon name={image} />
            <b>{title}</b>
          </Link>
        ))}
      </div>
      <div className="stats">
        <div>
          <b>{count}</b>
          <span>séries publicadas</span>
        </div>
        <div>
          <b>{sources}</b>
          <span>fontes</span>
        </div>
      </div>
    </div>
  );
}
