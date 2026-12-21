"use client";

import { Popover } from "@base-ui/react/popover";
import { useRouter } from "next/navigation";
import { useContext } from "react";
import { number } from "../domain/numbers";
import { dayChange } from "../domain/stock-figures";
import { stockPath } from "../domain/stock-path";
import type { DailyPrice, StockCompany } from "../domain/stock-types";
import { OverlayHost } from "./primitives";
import { Choice } from "./choice";
import { StockChange } from "./stock-change";
import { StockSourceNote } from "./stock-source-note";

function HelpButton() {
  const host = useContext(OverlayHost);
  return (
    <Popover.Root>
      <Popover.Trigger className="btn stock-help-button" aria-label="Como ler as velas">
        <svg viewBox="0 0 24 24" aria-hidden="true">
          <circle cx="12" cy="12" r="9" />
          <path d="M9.5 9a2.5 2.5 0 1 1 4 2c-1 .6-1.5 1.2-1.5 2.5M12 16v1" />
        </svg>
      </Popover.Trigger>
      <Popover.Portal container={host ?? undefined}>
        <Popover.Positioner className="stock-help-position" side="bottom" align="end" sideOffset={8} collisionPadding={8}>
          <Popover.Popup className="card stock-help">
            <Popover.Title render={<h6 />}>Como ler as velas</Popover.Title>
            <p>O corpo mostra a distância entre abertura e fechamento: a cor de alta quando o preço sobe e a cor de queda quando cai.</p>
            <p>O pavio mostra a máxima e a mínima do período. As barras no pé do gráfico mostram o volume.</p>
          </Popover.Popup>
        </Popover.Positioner>
      </Popover.Portal>
    </Popover.Root>
  );
}

/** Company picker, latest price and day change, with the B3 COTAHIST source note. */
export function StockHeader({ company, companies, last }: { company: StockCompany; companies: StockCompany[]; last: DailyPrice }) {
  const router = useRouter();
  const options = companies.map((item): [string, string] => [item.code, `${item.name} · ${item.code}`]);
  return (
    <header className="stock-header">
      <div className="stock-identity">
        <Choice label="Ação" value={company.code} options={options} triggerText={company.name} onChange={(code) => router.push(stockPath(code))} />
        <span className="meta">{company.code}</span>
        <StockSourceNote lastDate={last.date} />
      </div>
      <strong className="stock-price">R$ {number(last.close)}</strong>
      <span className="stock-day-change">
        <StockChange change={dayChange(last)} suffix=" no dia" />
      </span>
      <HelpButton />
    </header>
  );
}
