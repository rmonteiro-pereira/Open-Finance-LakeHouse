import { number } from "../domain/numbers";
import { ChangeLabel } from "./change-label";

function arrow(change: number): string {
  if (change > 0) return "▲ ";
  if (change < 0) return "▼ ";
  return "→ ";
}

/** A percentage change with an arrow and a sign, so the direction does not rely on colour. */
export function StockChange({ change, suffix = "" }: { change: number; suffix?: string }) {
  const sign = change >= 0 ? "+" : "";
  return <ChangeLabel value={change} text={`${arrow(change)}${sign}${number(change)}%${suffix}`} />;
}
