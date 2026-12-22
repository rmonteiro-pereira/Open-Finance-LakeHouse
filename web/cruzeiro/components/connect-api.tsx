import { ConnectionAddress } from "./connection-address";
import { CodeTokens } from "./code-tokens";
import { CopyButton } from "./copy-button";
import { excelQuery, sheetsFormulas, sheetsScript } from "../domain/connect-examples";
import { ACCESS_PATH } from "../domain/account-routes";

/** Public API documentation in the approved markup. */
export function ConnectApi({ origin, example, response }: { origin: string; example: string; response: string }) {
  return (
    <>
      <div className="titlebar">
        <div className="name-row">
          <span className="name-bar"></span>
          <div className="heading">
            <h5>{"Conectar"}</h5>
            <p className="meta">{"Leve os dados para o seu programa."}</p>
          </div>
        </div>
      </div>
      <ApiSteps origin={origin} example={example} response={response} />
      <ApiSpreadsheet origin={origin} />
      <ApiLimits />
      <ApiErrors />
      <ApiEndpoints origin={origin} />
    </>
  );
}

function ApiSteps({ origin, example, response }: { origin: string; example: string; response: string }) {
  return (
    <article className="card">
      <h6>{"Sua primeira consulta em três passos"}</h6>
      <ol>
        <li>
          <a href={ACCESS_PATH}>{"Entre e peça acesso"}</a>
          {". O titular, que administra o Cruzeiro, aprova o pedido e você passa a ser Membro."}
        </li>
        <li>
          {"Crie uma chave com a permissão de ler os valores das séries e "}
          <span className="whole-word">{"guarde-a"}</span>
          {"."}
        </li>
        <li>{"Troque a chave de exemplo pela sua e execute a consulta."}</li>
      </ol>
      <p>
        {"\n                Endereço da API:\n                "}
        <ConnectionAddress origin={origin} suffix="api/v1" />
      </p>
      <pre className="code" id="exemplo-copiar">
        <CodeTokens text={example} />
      </pre>
      <CopyButton target="exemplo-copiar" label="Copiar exemplo" />
      <p className="meta">
        {"Substitua SUA_CHAVE pela sua chave. Use o cabeçalho "}
        <code>{"Authorization: Bearer"}</code>
        {" seguido da sua chave completa."}
      </p>
      <h6>{"Resposta de exemplo"}</h6>
      <pre className="code" id="resposta-copiar">
        <CodeTokens text={response} />
      </pre>
      <p>{"A resposta traz a data da versão dos dados e, se houver mais páginas, um código para continuar a consulta."}</p>
      <CopyButton target="resposta-copiar" label="Copiar resposta" />
    </article>
  );
}

function ApiSpreadsheet({ origin }: { origin: string }) {
  return (
    <article className="card">
      <h6>{"Exemplo pronto: Selic, IPCA e Tesouro na sua planilha"}</h6>
      <p>{"No Google Planilhas, uma função própria busca os valores com a sua chave. A chave fica nas propriedades do script, e não numa célula, então compartilhar a planilha não compartilha a chave."}</p>
      <pre className="code" id="planilha-script">
        <CodeTokens text={sheetsScript(origin)} />
      </pre>
      <CopyButton target="planilha-script" label="Copiar script" />
      <p>{"Depois, use a função em qualquer célula. A data inicial vai no formato ano-mês-dia; o Tesouro pede também o título."}</p>
      <pre className="code" id="planilha-formulas">
        <CodeTokens text={sheetsFormulas()} />
      </pre>
      <CopyButton target="planilha-formulas" label="Copiar fórmulas" />
      <p>{"No Excel, use Dados > Obter Dados > Consulta Nula, abra o Editor Avançado e cole a consulta abaixo."}</p>
      <pre className="code" id="planilha-excel">
        <CodeTokens text={excelQuery(origin)} />
      </pre>
      <CopyButton target="planilha-excel" label="Copiar consulta do Excel" />
      <p className="meta">{"Os dois exemplos trazem a fonte de cada série e a condição de uso dela. Mantenha esse crédito quando mostrar os dados a outras pessoas. Algumas fontes pedem só o crédito; outras não permitem republicar."}</p>
    </article>
  );
}

function ApiLimits() {
  return (
    <article className="card">
      <h6>{"Permissões e limites"}</h6>
      <p>{"Marque apenas as permissões de que seu programa precisa: ver o catálogo, ler os valores das séries e baixar arquivos."}</p>
      <p>{"Cada chave permite 60 consultas por minuto, 10.000 por dia e 30 arquivos por hora. O dono pode ajustar esses limites até 600 por minuto, 100.000 por dia e 300 arquivos por hora."}</p>
      <p>{"Você pode ter até 10 chaves ativas."}</p>
    </article>
  );
}

function ApiErrors() {
  return (
    <article className="card table-card">
      <h6>{"Quando a consulta é recusada"}</h6>
      <table className="grid">
        <thead>
          <tr>
            <th scope="col">{"Resposta"}</th>
            <th scope="col">{"O que fazer"}</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"400"}</code>
              {" · Parâmetro inválido ou obrigatório"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"Confira os parâmetros. Para consultar o Tesouro Direto, informe o "}
              <code>{"bond"}</code>
              {" de um título do catálogo."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"401"}</code>
              {" · Chave ausente ou inválida"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"Envie uma chave válida no cabeçalho "}
              <code>{"Authorization: Bearer"}</code>
              {"."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"403"}</code>
              {" · Acesso não permitido"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"A chave não tem a permissão necessária ou os dados não podem ser redistribuídos. Confira a permissão e as condições de uso dos dados.\n                    "}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"404"}</code>
              {" · Não encontrado"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"Confira o endereço, a chave da série ou do título e o intervalo de datas."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"409"}</code>
              {" · Dados atualizados"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"Os dados mudaram durante a paginação. Recomece a consulta sem o cursor anterior."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"429"}</code>
              {" · Limite atingido"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"A resposta informa o tempo de espera. Aguarde esse tempo antes de tentar novamente."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Resposta"}</span>
              <code>{"503"}</code>
              {" · Indisponível"}
            </td>
            <td>
              <span className="cell-label">{"O que fazer"}</span>
              {"O serviço está indisponível. Tente mais tarde."}
            </td>
          </tr>
        </tbody>
      </table>
    </article>
  );
}

function ApiEndpoints({ origin }: { origin: string }) {
  return (
    <article className="card table-card">
      <h6>{"Endereços"}</h6>
      <p>
        {"\n                Todos os endereços abaixo começam com\n                "}
        <ConnectionAddress origin={origin} suffix="api/v1" />
      </p>
      <table className="grid">
        <thead>
          <tr>
            <th scope="col">{"Método e endereço"}</th>
            <th scope="col">{"Uso e parâmetros"}</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /series"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Ver o catálogo. Filtros: "}
              <code>{"source"}</code>
              {" (fonte), "}
              <code>{"domain"}</code>
              {" (domínio) e "}
              <code>{"frequency"}</code>
              {" (frequência)."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /series/{chave}"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Ver detalhes de uma série. Exemplos de chave: "}
              <code>{"selic"}</code>
              {", "}
              <code>{"ipca"}</code>
              {" e "}
              <code>{"usd_brl"}</code>
              {"."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /series/{chave}/observations"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Ler valores. "}
              <code>{"from"}</code>
              {" e "}
              <code>{"to"}</code>
              {" delimitam as datas; "}
              <code>{"limit"}</code>
              {" aceita até 10000; "}
              <code>{"cursor"}</code>
              {" continua a paginação; "}
              <code>{"format"}</code>
              {" pode ser "}
              <code>{"json"}</code>
              {" ou "}
              <code>{"csv"}</code>
              {"."}
              <p>
                {"Para o Tesouro Direto, veja "}
                <code>{"bond_keys"}</code>
                {" em "}
                <code>{"GET /series/tesouro_direto"}</code>
                {" e envie a chave em "}
                <code>{"bond"}</code>
                {" para ler a taxa indicativa de venda em % ao ano."}
              </p>
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /tables"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Ver o catálogo de tabelas."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /tables/{nome}/file"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Baixar o arquivo de uma tabela."}
            </td>
          </tr>
          <tr>
            <td>
              <span className="cell-label">{"Método e endereço"}</span>
              <code>{"GET /status"}</code>
            </td>
            <td>
              <span className="cell-label">{"Uso e parâmetros"}</span>
              {"Consultar a situação dos dados."}
            </td>
          </tr>
        </tbody>
      </table>
    </article>
  );
}
