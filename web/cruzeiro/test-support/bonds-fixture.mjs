/*
 * Usage: bun bonds-fixture.mjs APPROVED_BONDS_HTML OUTPUT_FILE
 *
 * Runs the functions of the approved bonds page on its own rows and writes the rows with the answers.
 * Only open data enters the file: Tesouro Direto quotes (Tesouro Transparente, ODbL).
 * The Selic target is left out, because the page dates it from the decision in force and the approved page from the last meeting.
 */
import fs from "node:fs";
import vm from "node:vm";

const [source, destination] = process.argv.slice(2);
const html = fs.readFileSync(source, "utf8");
const payload = html.match(/<script type="application\/json" id="curve-data">(.*?)<\/script>/s)[1];
const script = html.slice(html.indexOf("const DATA = JSON.parse(")).split("</script>")[0];

/** The page writes its texts into elements. These keep the last text and accept everything else. */
const elements = new Map();
function fakeElement() {
  const attributes = { textContent: "", innerHTML: "", hidden: false, value: "", style: {}, dataset: {}, classList: { add() {}, toggle() {} }, children: [] };
  const known = { append() {}, replaceChildren() {}, setAttribute() {}, querySelectorAll: () => [], querySelector: () => fakeElement(), getBoundingClientRect: () => ({ height: 0 }) };
  return Object.assign(attributes, known);
}
function elementById(id) {
  if (!elements.has(id)) elements.set(id, fakeElement());
  return elements.get(id);
}
elementById("curve-data").textContent = payload;
const document = {
  getElementById: elementById,
  querySelector: () => fakeElement(),
  querySelectorAll: () => [],
  createElement: fakeElement,
  createElementNS: fakeElement,
  // The page starts when its fonts are ready. Here it never starts, and the functions are called one by one.
  fonts: { ready: new Promise(() => {}) },
};
const window = { addEventListener() {}, innerWidth: 1440 };
const context = vm.createContext({ document, window, innerWidth: 1440, location: { hash: "" }, URLSearchParams, Intl, Date });
vm.runInContext(script, context);

/*
 * The last day, the first one, a day in the middle, a day with missing buy rates and prices or the first one without a quoted bond,
 * and the first days of bonds that did not exist a month before.
 */
const answers = vm.runInContext(
  `(() => {
    const oneUnit = (text) => text.replace(/(?<![\\d.,])([+−-]?1) pontos-base/g, "$1 ponto-base");
    const plain = (markup) => oneUnit(markup.replace(/<[^>]+>/g, "|").replace(/\\|+/g, "|"));
    const young = DATA.bonds.filter((bond) => !bond.withoutQuote && bond.first > "2022-06-01").map((bond) => bond.first);
    const days = [...new Set([DATA.dates.at(-1), DATA.dates[0], DATA.dates[600], young[0], young.at(-1)])].sort();
    const usedDays = new Set();
    const cases = [];
    for (const day of days) for (const kind of Object.keys(kinds)) for (const comparison of [1, 7, 30, 365]) {
      Object.assign(titleState, { day, kind, comparison, bond: null, others: [] });
      if (!typeRows().length) continue;
      chooseDefault();
      renderTitleTables();
      const earlierDay = comparisonDay() ?? null;
      usedDays.add(day);
      if (earlierDay) usedDays.add(earlierDay);
      cases.push({
        day, kind, comparison, earlierDay,
        opening: oneUnit(titleOpening()),
        reasons: element("missing-reasons").textContent,
        defaultBond: titleState.bond == null ? null : bondInfo(titleState.bond).key,
        changes: typeRows().map((row) => [bondInfo(row[0]).key, changePoints(row)]),
      });
    }
    const sheets = days.flatMap((day) => {
      Object.assign(titleState, { day, comparison: 30 });
      return titleRows().map((row) => {
        titleState.bond = row[0];
        renderBondSheet();
        return { day, key: bondInfo(row[0]).key, name: bondName(row[0]), code: bondCode(bondInfo(row[0])), figures: plain(element("bond-numbers").innerHTML) };
      });
    });
    const lastDay = DATA.dates.at(-1);
    Object.assign(titleState, { day: lastDay, kind: "pre", comparison: 30 });
    const historyKeys = ["LTN:2032-01-01", "NTN-F:2029-01-01"];
    const histories = historyKeys.map((key) => {
      const id = DATA.bonds.findIndex((bond) => bond.key === key);
      const windows = [30, 90, 180, 365].map((period) => {
        titleState.period = period;
        const rows = historyFor(id);
        historySummary("rate-summary", rows, 1);
        historySummary("price-summary", rows, 2, true);
        return { period, firstDay: ago(period), count: rows.length, rate: plain(element("rate-summary").innerHTML), price: plain(element("price-summary").innerHTML) };
      });
      titleState.period = 365;
      return { key, rows: historyFor(id), windows };
    });
    const identity = (id) => [DATA.bonds[id].key, "Tesouro " + DATA.bonds[id].name, DATA.bonds[id].first, !DATA.bonds[id].withoutQuote];
    const rows = Object.fromEntries([...usedDays].sort().map((day) => [day, titleRows(day)]));
    return JSON.stringify({ bonds: DATA.bonds.map((_, id) => identity(id)), rows, cases, sheets, lastDay, histories });
  })()`,
  context,
);
const fixture = JSON.parse(answers);
// One line per part keeps the file readable in a review without the formatter.
const parts = Object.entries(fixture).map(([name, value]) => `${JSON.stringify(name)}:${JSON.stringify(value)}`);
fs.writeFileSync(destination, `{\n${parts.join(",\n")}\n}\n`);
console.log(`${fixture.cases.length} sentences, ${fixture.sheets.length} bond sheets and ${fixture.histories.length} histories exported from the approved page`);
