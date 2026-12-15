import { NameRow } from "../components/series-facts";
/** Loading remains explicit while the public snapshot is being read. */
export default function Loading() {
  return (
    <>
      <NameRow title="Carregando os dados" subtitle="Aguarde a leitura dos valores." />
      <div className="kpis" role="status" aria-label="Carregando">
        {Array.from({ length: 6 }, (_, index) => (
          <div className="kpi skeleton" key={index}>
            <span className="shimmer" />
            <span className="shimmer" />
            <span className="shimmer" />
            <span className="shimmer" />
          </div>
        ))}
      </div>
    </>
  );
}
