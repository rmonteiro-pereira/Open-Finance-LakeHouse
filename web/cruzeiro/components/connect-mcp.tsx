import { ConnectionAddress } from "./connection-address";
import { ACCESS_PATH } from "../domain/account-routes";

/** Public MCP documentation in the approved markup. */
export function ConnectMcp({ origin }: { origin: string }) {
  return (
    <>
      <div className="titlebar">
        <div className="name-row">
          <span className="name-bar"></span>
          <div className="heading">
            <h5>{"Conectar"}</h5>
            <p className="meta">{"Use os dados no seu assistente."}</p>
          </div>
        </div>
      </div>
      <article className="card">
        <h6>{"Ligue um assistente de IA aos dados do Cruzeiro."}</h6>
        <ol>
          <li>
            <a href={ACCESS_PATH}>{"Crie uma chave"}</a>
            {" e "}
            <span className="whole-word">{"guarde-a"}</span>
            {"."}
          </li>
          <li>
            {"\n                  Adicione o endereço "}
            <ConnectionAddress origin={origin} suffix="mcp" />
            {" e sua chave\n                  no cabeçalho "}
            <code>{"Authorization: Bearer"}</code>
            {".\n                "}
          </li>
          <li>{"Faça uma pergunta, como “Qual é a meta da taxa Selic mais recente?”."}</li>
        </ol>
        <p>{"A chave vai depois de Bearer, separada por um espaço."}</p>
      </article>
      <article className="card">
        <h6>{"O que o assistente pode fazer"}</h6>
        <ul>
          <li>{"list_series — Listar séries"}</li>
          <li>{"get_series — Ver uma série"}</li>
          <li>{"get_observations — Ler valores"}</li>
          <li>{"list_tables — Listar tabelas"}</li>
          <li>{"get_status — Ver a situação dos dados"}</li>
        </ul>
        <p>{"get_observations lê até 500 valores por página. A conexão só lê os dados. Ela usa os limites e as permissões da sua chave."}</p>
        <p>
          {"Para ler a taxa indicativa de venda do Tesouro Direto, consulte "}
          <code>{"get_series"}</code>
          {" com a chave "}
          <code>{"tesouro_direto"}</code>
          {" e passe um dos "}
          <code>{"bond_keys"}</code>
          {" como "}
          <code>{"bond"}</code>
          {" em "}
          <code>{"get_observations"}</code>
          {"."}
        </p>
        <p>{"Programas que só conectam por login ainda não funcionam."}</p>
      </article>
    </>
  );
}
