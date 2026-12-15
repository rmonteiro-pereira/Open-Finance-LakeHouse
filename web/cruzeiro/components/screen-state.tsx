import Link from "next/link";
import Loading from "../app/loading";
import { field, queryHref, type Query } from "../domain/query";

/** The approved public data states can be inspected without substituting sample values. */
export function ScreenState({ query, path }: { query: Query; path: string }) {
  const state = field(query, "state");
  const retry = queryHref(path, query, { state: "" });
  if (state === "loading") return <Loading />;
  if (state === "error")
    return (
      <section className="notice" role="alert">
        <h1>Os dados não puderam ser carregados</h1>
        <p>Tente novamente. Você também pode escolher outra série no catálogo.</p>
        <Link className="btn" href={retry}>
          Tentar de novo
        </Link>
      </section>
    );
  if (state === "empty")
    return (
      <section className="card empty">
        <h2>Nenhum dado disponível</h2>
        <p>Escolha outra série ou tente carregar novamente.</p>
        <Link className="btn" href={retry}>
          Tentar de novo
        </Link>
      </section>
    );
  return null;
}
/** Incomplete or long descriptions keep their full text above the available observations. */
export function StateNotice({ query, path }: { query: Query; path: string }) {
  if (field(query, "state") === "partial")
    return (
      <div className="notice" role="status">
        Parte dos dados está indisponível. Os valores publicados continuam acessíveis.
        <Link className="btn" href={queryHref(path, query, { state: "" })}>
          Tentar de novo
        </Link>
      </div>
    );
  if (field(query, "state") === "long")
    return (
      <div className="notice">
        Série histórica de indicadores econômicos e financeiros com informação detalhada sobre a frequência, o prazo de atualização e a origem dos valores publicados para consulta pública.
      </div>
    );
  return null;
}
