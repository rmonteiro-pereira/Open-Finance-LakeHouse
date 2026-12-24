// The build runs the layout without a request, where `connection()` never answers. No page may be drawn there, because a loading page would keep that day.
import { expect, mock, setSystemTime } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";

const request = Promise.withResolvers();
mock.module("next/server", () => ({ connection: () => request.promise }));
mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/font/local", () => ({ default: () => ({ variable: "", style: { fontFamily: "Manrope" } }) }));
mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/copom", useRouter: () => ({ push() {} }) }));
globalThis.fetch = () => Promise.reject(new Error("no snapshot in this test"));

const { default: RootLayout } = await import("../app/layout");
const { default: CopomLoadingRoute } = await import("../app/renda-fixa/copom/loading");
const { default: BondsLoadingRoute } = await import("../app/renda-fixa/titulos/loading");

/** The asynchronous part of the layout, which holds the pages. */
function findShell(node) {
  if (Array.isArray(node)) return node.map(findShell).find(Boolean);
  if (!node?.props) return undefined;
  return node.type?.constructor.name === "AsyncFunction" ? node : findShell(node.props.children);
}

const page = createElement("main");
const shell = findShell(RootLayout({ children: page }));
let isDrawn = false;
const drawn = shell.type(shell.props).then((result) => {
  isDrawn = true;
  return result;
});
await Bun.sleep(20);
expect(isDrawn).toBe(false);
request.resolve();
expect((await drawn).props.children).toBe(page);

/** The rows of the first table of a loading page that is drawn on a day. */
function rowsOn(day, Loading) {
  setSystemTime(new Date(`${day}T12:00:00Z`));
  return renderToStaticMarkup(createElement(Loading)).split("<tbody>")[1].split("</tbody>")[0].match(/<tr/g).length;
}
expect(["2026-12-24", "2027-01-05"].map((day) => rowsOn(day, CopomLoadingRoute))).toEqual([16, 24]);
expect(["2026-12-24", "2027-01-05"].map((day) => rowsOn(day, BondsLoadingRoute))).toEqual([11, 9]);
