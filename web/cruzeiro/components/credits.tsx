import Link from "next/link";

/** The chart library's notice, exactly as shipped with the library (including its own punctuation). */
const CHART_LIBRARY_NOTICE = "TradingView Lightweight Charts™\nCopyright (с) 2025 TradingView, Inc. https://www.tradingview.com/";

type Credit = { termsLabel?: string; name: string; use: string; licence: string; site: string; licenceFile?: string; noticeFile?: string; notice?: string };

const credits: Credit[] = [
  {
    name: "Tesouro Transparente",
    use: "Cotações indicativas, vendas e recompras do Tesouro Direto nas páginas de renda fixa.",
    licence: "Open Database License (ODbL) 1.0",
    site: "https://www.tesourotransparente.gov.br/ckan/dataset/taxas-dos-titulos-ofertados-pelo-tesouro-direto",
    licenceFile: "https://opendatacommons.org/licenses/odbl/1-0/",
  },
  {
    name: "B3, arquivos COTAHIST",
    termsLabel: "Condição",
    use: "Preços diários das ações.",
    licence: "Fonte: B3, arquivos COTAHIST; uso não comercial",
    site: "https://www.b3.com.br/",
  },
  {
    name: "Banco Central do Brasil, pesquisa Focus",
    use: "Selic esperada para cada reunião na página do Copom.",
    licence: "Open Database License (ODbL) 1.0",
    site: "https://dadosabertos.bcb.gov.br/dataset/expectativas-mercado",
    licenceFile: "https://opendatacommons.org/licenses/odbl/1-0/",
  },
  {
    name: "TradingView Lightweight Charts™ 5.3.0",
    use: "Gráficos de velas, volume e minigráficos da página de ações.",
    licence: "Apache License 2.0",
    licenceFile: "/licencas/lightweight-charts-5.3.0/LICENSE",
    noticeFile: "/licencas/lightweight-charts-5.3.0/NOTICE",
    notice: CHART_LIBRARY_NOTICE,
    site: "https://www.tradingview.com/",
  },
  { name: "Manrope", use: "Fonte do texto.", licence: "SIL Open Font License 1.1", site: "https://fonts.google.com/specimen/Manrope" },
  { name: "Geist Mono", use: "Fonte dos números e códigos.", licence: "SIL Open Font License 1.1", site: "https://vercel.com/font" },
];

function CreditEntry({ credit }: { credit: Credit }) {
  return (
    <div className="card">
      <h6>{credit.name}</h6>
      <p>
        {credit.use} {credit.termsLabel ?? "Licença"}: {credit.licence}.
      </p>
      {credit.notice && <p className="credits-notice">{credit.notice}</p>}
      <p>
        <a href={credit.site}>{credit.site}</a>
        {credit.licenceFile && (
          <>
            {" · "}
            <a href={credit.licenceFile}>Texto da licença</a>
          </>
        )}
        {credit.noticeFile && (
          <>
            {" · "}
            <a href={credit.noticeFile}>Aviso (NOTICE)</a>
          </>
        )}
      </p>
    </div>
  );
}

/** Third-party software, fonts and data the pages use, with the licence texts and notices their terms ask for. */
export function Credits() {
  return (
    <>
      <div className="name-row">
        <span className="name-bar" aria-hidden="true" />
        <div>
          <h5>Créditos e licenças</h5>
          <span className="meta">Terceiros</span>
        </div>
      </div>
      <p className="meta">
        Software, fontes e dados de terceiros usados nesta página. As fontes das séries aparecem em cada série e em <Link href="/painel">Publicação por fonte</Link>, no Painel.
      </p>
      <div className="credits-list">
        {credits.map((credit) => (
          <CreditEntry credit={credit} key={credit.name} />
        ))}
      </div>
    </>
  );
}
