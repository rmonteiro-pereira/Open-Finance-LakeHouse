import { expect, mock, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { Catalog } from "./catalog";

mock.module("next/navigation", () => ({ useRouter: () => ({ push() {}, replace() {} }), usePathname: () => "/series" }));

const series = Array.from({ length: 34 }, (_, index) => ({
  key: `fixture_${index}`,
  label: `Série ${index}`,
  code: `Código ${index}`,
  sourceLabel: "Fonte",
  family: "Juros",
  frequencyLabel: "Mensal",
  last_date: "2026-12-01",
  onTime: true,
  unit: "percent",
  points: [["2026-12-01", index]],
  layer: "prata",
}));

test("phone page three survives desktop clamping and owns its canonical row queries", () => {
  const view = Catalog({ series, query: { page: "3", selected: "none" }, publication: "20/12/2026" });
  const layout = view.props.children.at(-1);
  expect(layout.props.compactRows.map(row => row.key)).toEqual(series.slice(15, 20).map(row => row.key));
  expect(layout.props.compactQuery).toMatchObject({ page: "3", size: "5", selected: "none" });
  expect(layout.props.cardQuery.page).toBe("1");
  expect(layout.props.tableQuery.page).toBe("1");
  expect(layout.props.compactPagination.props.page).toBe(3);
  expect(layout.props.pagination.props.page).toBe(1);
  const markup = renderToStaticMarkup(createElement(Catalog, { series, query: { page: "3", selected: "none" }, publication: "20/12/2026" }));
  expect(markup).toContain("16 a 20 de 34");
});

test("each layout clamps an excessive page using its own page size", () => {
  const view = Catalog({ series, query: { page: "999", selected: "none" }, publication: "20/12/2026" });
  const layout = view.props.children.at(-1);
  expect(layout.props.compactQuery.page).toBe("6");
  expect(layout.props.cardQuery.page).toBe("1");
  expect(layout.props.compactRows.map(row => row.key)).toEqual(series.slice(30).map(row => row.key));
});
