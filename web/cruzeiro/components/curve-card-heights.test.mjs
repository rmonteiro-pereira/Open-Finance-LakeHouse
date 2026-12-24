import { expect, test } from "bun:test";
import { balancedHistoryHeights, HISTORY_PLOT_HEIGHTS } from "./curve-card-heights";

test("both cards of the histories row end together, one pixel below the usual height of the taller one", () => {
  const [history, forwards] = HISTORY_PLOT_HEIGHTS;
  expect(balancedHistoryHeights([300, 100])).toEqual([history + 1, history + 201]);
  expect(balancedHistoryHeights([100, 200])).toEqual([forwards + 101, forwards + 1]);
  // Measured again with the new heights, the texts are the same, so the pixel is added once.
  const texts = [320.5, 161.25];
  const [left, right] = balancedHistoryHeights(texts);
  expect(texts[0] + left).toBe(texts[1] + right);
});
