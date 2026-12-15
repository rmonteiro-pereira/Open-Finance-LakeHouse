"use client";
/** Public snapshot failures offer a retry without exposing server diagnostics. */
export default function ErrorPage({ reset }: { reset: () => void }) {
  return (
    <section className="notice" role="alert">
      <h1>Os dados não puderam ser carregados</h1>
      <p>Tente novamente. Você também pode escolher outra série no catálogo.</p>
      <div className="acts">
        <button className="btn" onClick={reset}>
          Tentar de novo
        </button>
        <a className="btn" href="/series">
          Ver catálogo
        </a>
      </div>
    </section>
  );
}
