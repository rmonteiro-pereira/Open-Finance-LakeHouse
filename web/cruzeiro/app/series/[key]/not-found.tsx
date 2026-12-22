import Link from "next/link";
/** Unknown or unavailable series do not expose an empty finished-looking page. */
export default function SeriesNotFound() {
  return (
    <section className="card empty">
      <h1>Esta série não foi encontrada</h1>
      <p>Escolha uma série disponível no catálogo.</p>
      <Link className="btn" href="/series">
        Ver séries
      </Link>
    </section>
  );
}
