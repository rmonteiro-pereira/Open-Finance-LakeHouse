import type { CurveFigure } from "../domain/curve-figures";
import { RateNumbers } from "./rate-numbers";
import { RateText } from "./rate-text";

/** The five numbers of the curve, with the unit of the slope smaller than its number. */
export function CurveNumbers({ figures }: { figures: CurveFigure[] }) {
  const drawn = figures.map(({ value, unit, ...figure }) => {
    const valueWithUnit = (
      <span className="slope-value">
        {value}
        <em>{unit}</em>
      </span>
    );
    return { ...figure, value: unit ? valueWithUnit : value };
  });
  return (
    <>
      <RateNumbers figures={drawn} />
      <p className="meta units">
        <RateText>Variações em pontos-base: 100 pontos-base equivalem a 1 ponto percentual.</RateText>
      </p>
    </>
  );
}
