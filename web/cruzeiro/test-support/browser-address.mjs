// Next has no public way to provide its router outside a page. These two imports are private, so a Next upgrade may move them and break the tests that use this file.
import { AppRouterContext } from "next/dist/shared/lib/app-router-context.shared-runtime";
import { PathnameContext } from "next/dist/shared/lib/hooks-client-context.shared-runtime";
import { createElement, Fragment } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { UrlContext } from "../components/url-controls";
import { trackRequestedQuery } from "../domain/requested-query";

/** Render a control that writes to the address, on a given page and query. Every address it asks for is added to `visited`. */
export function renderAtAddress(element, { path = "/renda-fixa", query = {}, visited = [] } = {}) {
  const router = { push: (href) => visited.push(href) };
  // The server renderer cannot start transitions, so navigations start at once here and never complete.
  const state = { requested: trackRequestedQuery(query), startNavigation: (navigate) => navigate() };
  const page = createElement(UrlContext.Provider, { value: state }, element);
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

/**
 * Click the buttons with these visible texts or accessible names, in order, before any navigation completes. Returns the addresses asked for.
 * `wrap` places the control inside the state it needs.
 */
export function addressesAfterClicks(Control, props, names, { query = {}, wrap = (control) => control } = {}) {
  const visited = [];
  function ClickedControl() {
    const buttons = [];
    collectButtons(createElement(Control, props), buttons);
    for (const name of names) {
      const isNamed = ({ props: button }) => button["aria-label"] === name || renderToStaticMarkup(createElement(Fragment, null, button.children)).includes(name);
      buttons.find(isNamed).props.onClick();
    }
    return null;
  }
  renderAtAddress(wrap(createElement(ClickedControl)), { query, visited });
  return visited;
}
