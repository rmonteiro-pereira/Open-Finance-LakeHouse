import { dateLabel } from "../domain/numbers";

/** Where the prices come from, with the date of the last close shown. */
export function StockSourceNote({ lastDate }: { lastDate: string }) {
  return <small className="stock-source">Fonte: B3, arquivos COTAHIST; uso não comercial · último fechamento em {dateLabel(lastDate)}</small>;
}
