import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { LoadingChips, LoadingControls, LoadingDay, LoadingDecisionKey, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingSelect, LoadingText } from "./rate-loading";
import { DecisionKey } from "./chart";
import { windowKind } from "./chart-rendering";
import { RateNumbers } from "./rate-numbers";
import { RateScreen } from "./rate-screen";
import { CurveText } from "./rate-text";
import { ToggleChips } from "./toggle-chips";

const figure = { name: "Juro de 5 anos", value: "13,52%", changes: "1 dia −4 · 1 mês +12", notes: ["Quanto o mercado pede por ano para manter a taxa fixa por cinco anos."] };
const visibleText = (html) => html.replace(/<[^>]+>/g, "");
const tagsOf = (html) => [...html.matchAll(/<\/?[a-z]+/g)].map(([tag]) => tag);

test("a loading page says what it waits for and shows no number", () => {
  const html = renderToStaticMarkup(
    h(
      RateScreen,
      { current: "curva", closing: h(LoadingText, null, "Taxas de ajuste de 18/12/2026."), reading: h(LoadingText, null, "Em 1 mês, o juro prefixado caiu."), loadingMessage: "Carregando as taxas" },
      h(LoadingNumbers, { key: "numbers", figures: [figure] }),
      h(LoadingControls, { key: "controls" }, h(LoadingDay, { key: "day" }), h(LoadingOptions, { key: "views", label: "Comparar com", options: ["1 dia", "1 semana"] })),
      h(LoadingPlot, { key: "plot", height: 460, phoneHeight: 370 }),
    ),
  );
  expect(html).toContain('aria-busy="true"');
  expect(html).toContain('<span class="loading-status" role="status">Carregando as taxas</span>');
  expect(visibleText(html)).not.toMatch(/\d/);
});

test("a bar breaks its lines where the text does, and writes no digit of it", () => {
  const bar = (Words) => renderToStaticMarkup(h(LoadingText, { Words }, "Queda de 12 pontos-base. Em 18/12/2026")).replace(/^<span[^>]*>|<\/span>$/g, "");
  expect(bar()).toBe('Queda de aa <span class="atomic">pontos-base.</span> Em <span class="atomic">aa/aa/aaaa</span>');
  expect(bar(CurveText)).toContain('<span class="atomic">pontos-base</span>. Em');
});

test("the loading strip has the same boxes and text lengths as the loaded one", () => {
  const loaded = renderToStaticMarkup(h(RateNumbers, { figures: [figure] }));
  const loading = renderToStaticMarkup(h(LoadingNumbers, { figures: [figure] }));
  const boxesOnly = loading.replace(/<span class="loading-bar"[^>]*>([^<]*)<\/span>/g, "$1");
  expect(tagsOf(boxesOnly)).toEqual(tagsOf(loaded));
  expect(visibleText(loading)).toHaveLength(visibleText(loaded).length);
});

test("the lines of the strip keep the width of their digits: the names are tabular and the small lines are not", () => {
  const html = renderToStaticMarkup(h(LoadingNumbers, { figures: [{ name: "Focus · fim de 2027", value: "10,25%", changes: "1 mês −25", notes: ["Em 37 dias."] }] }));
  expect(visibleText(html)).toBe("Focus · fim de BRBRaa,aa%t mês −EeEm cF dias.");
});

test("the controls keep their place but cannot be used", () => {
  const html = renderToStaticMarkup(h(LoadingControls, null, h(LoadingDay)));
  expect(html).toStartWith('<div class="controls loading-content" aria-hidden="true" inert="">');
  expect(html.match(/<button type="button"(?: id="last")? disabled="">/g)).toHaveLength(3);
  expect(html).toContain('<input id="day" type="text" disabled=""/>');
});

test("the loading chips have the boxes of the loaded ones and cannot be used", () => {
  const chips = [{ value: "a", label: "Linha inventada", pressed: true, sample: h("svg") }];
  const loading = renderToStaticMarkup(h(LoadingChips, { id: "chips", chips }));
  const loaded = renderToStaticMarkup(h(ToggleChips, { id: "chips", label: "Linhas", chips, onToggle() {} }));
  expect(loading).toStartWith('<div class="curve-tags loading-content" id="chips" aria-hidden="true" inert="">');
  expect(tagsOf(loading.replace(/<span class="loading-bar"[^>]*>([^<]*)<\/span>/g, "$1"))).toEqual(tagsOf(loaded));
});

test("a chart block has the height of each window, and only the ones given", () => {
  const styleOf = (props) => renderToStaticMarkup(h(LoadingPlot, props)).match(/style="([^"]*)"/)[1];
  expect(styleOf({ height: 460 })).toBe("--loading-plot-height:460px;--loading-plot-medium-height:460px;--loading-plot-phone-height:460px");
  expect(styleOf({ height: 460, mediumHeight: 440, phoneHeight: 370, leastHeight: 150, textsHeight: 211, fillsCard: true })).toBe(
    "--loading-plot-height:460px;--loading-plot-medium-height:440px;--loading-plot-phone-height:370px;--loading-plot-least-height:150px;--loading-plot-texts-height:211px;flex-grow:1",
  );
});

const ratePagesStyle = readFileSync(new URL("../app/rate-pages.css", import.meta.url), "utf8");

test("a chart block changes its height in the same windows as a chart", () => {
  const limits = [...ratePagesStyle.matchAll(/@media \(max-width: ([\d.]+)px\) \{\s*\.curve-screen \.loading-plot \{\s*height: var\(--loading-plot-(\w+)-height\)/g)];
  const kindOf = (width) => limits.reduce((kind, [, limit, name]) => (width <= Number(limit) ? name : kind), "wide");
  for (const width of [390, 599, 600, 900, 901, 1100, 1101, 1920]) expect([width, kindOf(width)]).toEqual([width, windowKind(width)]);
});

test("the loading key has both texts of the loaded one", () => {
  expect(visibleText(renderToStaticMarkup(h(LoadingDecisionKey)))).toBe(visibleText(renderToStaticMarkup(h(DecisionKey))));
});

/** Whether the style sheets make a key without a drawing show signs, on a page at a window width. */
function waitsWithSigns(page, width) {
  const styles = ["rate-pages", "curve-page", "copom-page", "bonds-page"].map((name) => readFileSync(new URL(`../app/${name}.css`, import.meta.url), "utf8")).join("\n");
  const blocks = styles.matchAll(/(?:@media ([^{]+)\{\s*)?(\.[^\s{,]+) \{\s*--waiting-signs: (\w+);\s*--waiting-changes: (\w+);/g);
  const applies = [...blocks].filter(([, media = "", selector]) => {
    const least = Number(/min-width: ([\d.]+)px/.exec(media)?.[1] ?? 0);
    const most = Number(/max-width: ([\d.]+)px/.exec(media)?.[1] ?? Infinity);
    return width >= least && width <= most && ["", page].includes(selector.replace(".curve-screen", ""));
  });
  const [, , , signs, changes] = applies.at(-1);
  expect([signs, changes].sort()).toEqual(["inline", "none"]);
  return signs === "inline";
}

test("a key whose chart is not drawn yet shows the text that the drawn chart needs in every window", () => {
  const signsAt = (page) => [390, 768, 960, 1100, 1280, 1366, 1440, 1920].filter((width) => waitsWithSigns(page, width));
  expect(signsAt(".titles-screen")).toEqual([390, 960, 1100]);
  expect(signsAt(".copom-screen")).toEqual([390, 1280]);
  expect(signsAt(".curve-page")).toEqual([390, 1280]);
  expect(signsAt('.curve-page[data-source="tesouro"]')).toEqual([390, 768, 960, 1100, 1280, 1366, 1440, 1920]);
  // Both a loading plot and a loaded one without its drawing wait, and a drawn one does not.
  expect(ratePagesStyle.match(/\.curve-screen \.loading-plot ~ \.decision-key \[data-key="(signs|numbers)"\]/g)).toHaveLength(2);
  expect(ratePagesStyle.match(/\.curve-screen \.plot:not\(:has\(svg\)\) ~ \.decision-key \[data-key="(signs|numbers)"\]/g)).toHaveLength(2);
});

test("a text whose lines hang on a pixel can keep the width of each digit", () => {
  const html = renderToStaticMarkup(h(LoadingText, { digits: "proportional" }, "10 mil, até 2028"));
  expect(visibleText(html)).toBe("tB mil, até EBEe");
});

test("buttons and options, which are as wide as their text, keep the width of each digit", () => {
  const options = ["1 semana", "27/01/2027"];
  expect(visibleText(renderToStaticMarkup(h(LoadingOptions, { label: "Comparar com", options })))).toEndWith("t semanaEF/Bt/EBEF");
  // The list of the browser has the tabular digits of the page.
  expect(visibleText(renderToStaticMarkup(h(LoadingSelect, { options })))).toBe("B semanaBR/BR/BRBR");
});

test("options with the same name keep keys of their own", () => {
  const keys = LoadingSelect({ options: ["27/01/2027", "27/01/2027", "1ª de 2028"] }).props.children.map(({ key }) => key);
  expect(new Set(keys).size).toBe(3);
});
