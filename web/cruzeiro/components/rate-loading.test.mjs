import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { LoadingChips, LoadingControls, LoadingDay, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingText } from "./rate-loading";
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
  const bar = (Text) => renderToStaticMarkup(h(LoadingText, { Text }, "Queda de 12 pontos-base. Em 18/12/2026")).replace(/^<span[^>]*>|<\/span>$/g, "");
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

test("a chart block reserves its height on both layouts", () => {
  expect(renderToStaticMarkup(h(LoadingPlot, { height: 460, phoneHeight: 370 }))).toContain('style="--loading-plot-height:460px;--loading-plot-phone-height:370px"');
  expect(renderToStaticMarkup(h(LoadingPlot, { height: 220 }))).toContain("--loading-plot-phone-height:220px");
});
