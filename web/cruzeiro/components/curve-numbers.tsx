import type { CurveFigure } from "../domain/curve-figures";
import { RateNumbers } from "./rate-numbers";
import { CurveText } from "./rate-text";

/** The five numbers of the curve, with the unit of the slope smaller than its number. */
export function CurveNumbers({ figures }: { figures: CurveFigure[] }) {
  const drawn = figures.map(({ value, unit, ...figure }) => {
    const valueWithUnit = (
      <span className="slope-value">
        {value}
        <em>
          <CurveText>{unit}</CurveText>
        </em>
      </span>
    );
    return { ...figure, value: unit ? valueWithUnit : value };
  });
  return (
    <>
      <RateNumbers figures={drawn} />
      <p className="meta units">
        <CurveText>Variações em pontos-base: 100 pontos-base equivalem a 1 ponto percentual.</CurveText>
      </p>
    </>
  );
}
