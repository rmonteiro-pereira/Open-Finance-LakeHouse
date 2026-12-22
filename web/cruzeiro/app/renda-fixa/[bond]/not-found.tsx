import Link from "next/link";
/** A bond that is not on offer does not expose an empty finished-looking page. */
export default function BondNotFound() {
  return (
    <section className="card empty">
      <h1>Este título não foi encontrado</h1>
      <p>Escolha um título do Tesouro Direto disponível na lista.</p>
      <Link className="btn" href="/renda-fixa">
        Ver títulos
      </Link>
    </section>
  );
}
