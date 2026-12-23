/** The parts of a page element that the charts use, so their drawing code runs in a test without a browser. */
export class PageElement {
  attributes = {};
  children = [];
  listeners = {};
  style = {};
  textContent = "";
  offsetWidth = 80;
  constructor(tag = "div", clientWidth = 0) {
    this.tag = tag;
    this.clientWidth = clientWidth;
  }
  setAttribute(name, value) {
    this.attributes[name] = String(value);
  }
  getAttribute(name) {
    return this.attributes[name] ?? null;
  }
  removeAttribute(name) {
    delete this.attributes[name];
  }
  append(...children) {
    this.children.push(...children);
  }
  prepend(...children) {
    this.children.unshift(...children);
  }
  replaceChildren(...children) {
    this.children = children;
  }
  contains(element) {
    return this.children.some((child) => child === element || child.contains(element));
  }
  /** Supports only a selector for one attribute, such as "[data-dot]". */
  querySelectorAll(selector) {
    const name = selector.slice(1, -1);
    return this.children.flatMap((child) => [...(name in child.attributes ? [child] : []), ...child.querySelectorAll(selector)]);
  }
  addEventListener(name, listener) {
    this.listeners[name] = listener;
  }
  focus() {
    document.activeElement = this;
    this.listeners.focus?.();
  }
  /** Drawings are as wide as their `width` attribute, and start at the corner of the page. */
  getBoundingClientRect() {
    return { left: 0, top: 0, width: Number(this.attributes.width ?? this.clientWidth) };
  }
  getBBox() {
    const { x, y } = this.attributes;
    return { x: Number(x), y: Number(y) - 12, width: this.textContent.length * 7, height: 15 };
  }
  set innerHTML(value) {
    throw new Error(`HTML interpreted: ${value}`);
  }
}

/** Run code on a page made of these elements, and give the real page back afterwards. */
export function onTestPage(run, windowWidth = 1440) {
  const { document, window } = globalThis;
  globalThis.document = { activeElement: null, createElement: (tag) => new PageElement(tag), createElementNS: (_, tag) => new PageElement(tag) };
  globalThis.window = { innerWidth: windowWidth };
  try {
    return run();
  } finally {
    globalThis.document = document;
    globalThis.window = window;
  }
}
