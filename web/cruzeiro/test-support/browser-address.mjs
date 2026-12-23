import { AppRouterContext } from "next/dist/shared/lib/app-router-context.shared-runtime";
import { PathnameContext } from "next/dist/shared/lib/hooks-client-context.shared-runtime";
import { createElement, Fragment } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { UrlState } from "../components/url-controls";

/** Render a control that writes to the address, on a given page and query. Every address it asks for is added to `visited`. */
export function renderAtAddress(element, { path = "/renda-fixa", query = {}, visited = [] } = {}) {
  const router = { push: (href) => visited.push(href) };
  const page = createElement(UrlState, { query }, element);
  const withPath = createElement(PathnameContext.Provider, { value: path }, page);
  return renderToStaticMarkup(createElement(AppRouterContext.Provider, { value: router }, withPath));
}

function collectButtons(node, found) {
  if (Array.isArray(node)) {
    for (const child of node) collectButtons(child, found);
    return;
  }
  if (!node?.props) return;
  if (node.type === "button") found.push(node);
  // A control made of another control shows its buttons only once that one is called.
  if (typeof node.type === "function") collectButtons(node.type(node.props), found);
  else collectButtons(node.props.children, found);
}

/** Click the button with this visible text or accessible name and return the addresses it asks for. `wrap` places the control inside the state it needs. */
export function addressesAfterClick(Control, props, name, { query = {}, wrap = (control) => control } = {}) {
  const visited = [];
  function ClickedControl() {
    const buttons = [];
    collectButtons(Control(props), buttons);
    const isNamed = ({ props: button }) => button["aria-label"] === name || renderToStaticMarkup(createElement(Fragment, null, button.children)).includes(name);
    buttons.find(isNamed).props.onClick();
    return null;
  }
  renderAtAddress(wrap(createElement(ClickedControl)), { query, visited });
  return visited;
}
