/** One element of a drawing that a person can choose. */
export type ChartOption = {
  key: string;
  element: SVGElement;
  /** What the option says to people who hear the chart. */
  spoken: string;
  /** Where the tooltip shows its values. */
  x: number;
};

type ChartChoice = {
  /** In the order in which the arrows move. */
  options: ChartOption[];
  chosenKey?: string;
  /** Names the group and says how to choose with the keyboard. */
  groupName: string;
  /** The option that a click beside every option means, if any. */
  optionNear: (event: MouseEvent) => string | undefined;
  onChoose: (key: string) => void;
  /** Show and hide the values at a horizontal position. */
  showAt: (x: number) => void;
  hide: () => void;
};

/** The option that has the keyboard focus. A new drawing replaces the options, and gives the focus back to this one. */
export function focusedOption(plot: HTMLElement): string | null {
  const focused = document.activeElement;
  if (!focused || !plot.contains(focused)) return null;
  return focused.getAttribute("data-dot") ?? focused.getAttribute("data-position");
}

/**
 * Turn elements of a drawing into a group of options, of which one is chosen, for pointer and keyboard.
 * The chart keeps one stop in the tab order: arrows move between options, and Enter or the space bar chooses one.
 * Moving does not choose, because a choice can make the page ask the server for data.
 */
export function makeChoosable(plot: HTMLElement, svg: SVGSVGElement, choice: ChartChoice, focusedKey: string | null) {
  const { options, chosenKey, onChoose } = choice;
  if (!options.length) return;

  function moveFocus(index: number) {
    const target = Math.max(0, Math.min(options.length - 1, index));
    options.forEach(({ element }, position) => element.setAttribute("tabindex", position === target ? "0" : "-1"));
    options[target].element.focus();
  }

  function pressKey(event: KeyboardEvent, index: number) {
    const targets: Record<string, number> = {
      ArrowLeft: index - 1,
      ArrowUp: index - 1,
      ArrowRight: index + 1,
      ArrowDown: index + 1,
      Home: 0,
      End: options.length - 1,
    };
    const chooses = event.key === "Enter" || event.key === " ";
    if (!chooses && !(event.key in targets)) return;
    event.preventDefault();
    // The plot has its own arrow keys, which move between values and not between options.
    event.stopPropagation();
    if (chooses) onChoose(options[index].key);
    else moveFocus(targets[event.key]);
  }

  function click(event: MouseEvent) {
    const own = options.find(({ element }) => element === event.target)?.key;
    const key = own ?? choice.optionNear(event);
    if (key !== undefined) onChoose(key);
  }

  const chosenIndex = options.findIndex(({ key }) => key === chosenKey);
  const tabStop = chosenIndex < 0 ? options.length - 1 : chosenIndex;
  options.forEach(({ key, element, spoken, x }, index) => {
    element.setAttribute("role", "radio");
    element.setAttribute("aria-label", spoken);
    element.setAttribute("aria-checked", String(key === chosenKey));
    element.setAttribute("tabindex", index === tabStop ? "0" : "-1");
    element.addEventListener("focus", () => choice.showAt(x));
    element.addEventListener("blur", choice.hide);
    element.addEventListener("keydown", (event) => pressKey(event, index));
  });
  svg.addEventListener("click", click);
  svg.setAttribute("role", "radiogroup");
  svg.setAttribute("aria-label", choice.groupName);
  // The plot is itself a named tab stop in other charts. Here the options are, and two would be read twice.
  plot.tabIndex = -1;
  plot.removeAttribute("role");
  plot.removeAttribute("aria-label");

  const focusedIndex = options.findIndex(({ key }) => key === focusedKey);
  if (focusedIndex >= 0) moveFocus(focusedIndex);
}
