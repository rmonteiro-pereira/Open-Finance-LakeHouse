import { Suspense } from "react";
import { SnapshotStatus } from "./snapshot-status";
import { ThemeToggle } from "./theme-toggle";

export default function HomePage() {
  return (
    <main className="shell">
      <header className="topbar">
        <span className="wordmark">CRUZEIRO</span>
        <ThemeToggle />
      </header>
      <section className="hero">
        <h1>Séries do mercado e da economia brasileira, coletadas e verificadas todo dia.</h1>
        <Suspense fallback={<p className="status">Lendo o estado dos dados</p>}>
          <SnapshotStatus />
        </Suspense>
      </section>
    </main>
  );
}
