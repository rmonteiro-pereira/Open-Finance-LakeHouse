import Link from "next/link";
/** An unknown address does not expose an empty finished-looking page. */
export default function NotFound() {
  return (
    <section className="card empty">
      <h1>Página não encontrada</h1>
      <p>O endereço pode ter mudado. Comece pelas séries disponíveis no catálogo.</p>
      <Link className="btn" href="/series">
        Ver séries
      </Link>
    </section>
  );
}
