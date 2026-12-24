import { mock } from "bun:test";
import { createElement, Fragment, useState } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { UrlContext } from "../components/url-controls";
import { trackRequestedQuery } from "../domain/requested-query";

/** Render a control that writes to the address, on a given page and query. Every address it asks for is added to `visited`. */
export function renderAtAddress(element, { path = "/renda-fixa", query = {}, visited = [] } = {}) {
  // A module replaced by one test file stays replaced for the next ones, so every render sets its own router and page.
  mock.module("next/navigation", () => ({ useRouter: () => ({ push: (href) => visited.push(href), replace() {} }), usePathname: () => path, useSearchParams: () => new URLSearchParams() }));
  // The server renderer cannot start transitions, so navigations start at once here and never complete.
  const state = { requested: trackRequestedQuery(query), startNavigation: (navigate) => navigate() };
  return renderToStaticMarkup(createElement(UrlContext.Provider, { value: state }, element));
}

function collectElements(tag, node, found) {
  if (Array.isArray(node)) {
    for (const child of node) collectElements(tag, child, found);
    return;
  }
  if (!node?.props) return;
  if (node.type === tag) found.push(node);
  // A control made of another control shows its elements only once that one is called.
  if (typeof node.type === "function") collectElements(tag, node.type(node.props), found);
  else collectElements(tag, node.props.children, found);
}
const collectButtons = (node, found) => collectElements("button", node, found);

/** The keys of the buttons of a control. A button whose key changes is made again, and the one in use then loses the keyboard focus. */
export function buttonKeys(Control, props) {
  const buttons = [];
  function ReadControl() {
    collectButtons(createElement(Control, props), buttons);
    return null;
  }
  renderAtAddress(createElement(ReadControl));
  return buttons.map(({ key }) => key);
}

/** Click a button on a page where every id exists. The page is there only during the click, because the server renderer runs without one. */
function clickOnPage(button, focused) {
  const page = globalThis.document;
  globalThis.document = { getElementById: (id) => ({ focus: () => focused.push(id) }) };
  try {
    button.props.onClick();
  } finally {
    globalThis.document = page;
  }
}

/**
 * Click the buttons with these visible texts or accessible names, in order, before any navigation completes. Returns the addresses asked for.
 * `wrap` places the control inside the state it needs. The id of every element that a click gives the focus to is added to `focused`.
 */
export function addressesAfterClicks(Control, props, names, { query = {}, wrap = (control) => control, focused = [] } = {}) {
  const visited = [];
  function ClickedControl() {
    const buttons = [];
    collectButtons(createElement(Control, props), buttons);
    for (const name of names) {
      const isNamed = ({ props: button }) => button["aria-label"] === name || renderToStaticMarkup(createElement(Fragment, null, button.children)).includes(name);
      clickOnPage(buttons.find(isNamed), focused);
    }
    return null;
  }
  renderAtAddress(wrap(createElement(ClickedControl)), { query, visited });
  return visited;
}

/** Pick these values, in order, in the only select of a control before any navigation completes. Returns the addresses asked for. */
export function addressesAfterPicks(Control, props, values, { query = {} } = {}) {
  const visited = [];
  function PickedControl() {
    const [hasPicked, setHasPicked] = useState(false);
    const selects = [];
    collectElements("select", createElement(Control, props), selects);
    if (hasPicked) return null;
    setHasPicked(true);
    for (const value of values) selects[0].props.onChange({ target: { value } });
    return null;
  }
  renderAtAddress(createElement(PickedControl), { query, visited });
  return visited;
}
