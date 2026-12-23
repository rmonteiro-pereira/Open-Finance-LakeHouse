/*
 * Usage: bun curve-fixture.mjs APPROVED_CURVE_HTML OUTPUT_FILE [tesouro|di]
 *
 * Runs the functions of the approved curve page on its own rows and writes the rows with the answers.
 * The file of the repository has only the open data of Tesouro Direto (Tesouro Transparente, ODbL).
 * The rows of B3 may not be redistributed, so "di" is refused for a file inside any git repository: keep it in a scratch folder.
 */
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";

const [page, destination, source = "tesouro"] = process.argv.slice(2);

/** Whether a file would be in a git repository. A worktree has a file named .git instead of a folder. */
function isInRepository(file) {
  // The file or its folder may be a link into a repository, so the real place is what counts.
  let folder = fs.existsSync(file) ? path.dirname(fs.realpathSync(file)) : fs.realpathSync(path.dirname(path.resolve(file)));
  while (!fs.existsSync(path.join(folder, ".git"))) {
    if (folder === path.dirname(folder)) return false;
    folder = path.dirname(folder);
  }
  return true;
}

if (!["tesouro", "di"].includes(source)) throw new Error(`Unknown source: ${source}`);
if (source === "di" && isInRepository(destination)) throw new Error("The rows of B3 must not be written inside a git repository.");
const html = fs.readFileSync(page, "utf8");
const payload = html.match(/<script type="application\/json" id="curve-data">(.*?)<\/script>/s)[1];
const script = html.slice(html.indexOf("const DATA = JSON.parse(")).split("</script>")[0];

/** The page writes its texts into elements. These keep the last text and accept everything else. */
const elements = new Map();
function fakeElement() {
  const attributes = { textContent: "", innerHTML: "", hidden: false, value: "", style: {}, dataset: {}, classList: { add() {}, remove() {}, toggle() {} }, children: [] };
  const known = { append() {}, replaceChildren() {}, setAttribute() {}, querySelectorAll: () => [], querySelector: () => fakeElement() };
  return Object.assign(attributes, known);
}
function elementById(id) {
  if (!elements.has(id)) elements.set(id, fakeElement());
  return elements.get(id);
}
elementById("curve-data").textContent = payload;
const document = {
  getElementById: elementById,
  // The page looks for the class of the other two pages to know that it is not one of them.
  querySelector: (selector) => (selector.includes("titles-screen") ? null : fakeElement()),
  querySelectorAll: () => [],
  createElement: fakeElement,
  createElementNS: fakeElement,
  // The page starts when its fonts are ready. Here it never starts, and the functions are called one by one.
  fonts: { ready: new Promise(() => {}) },
};
const window = { addEventListener() {}, innerWidth: 1440 };
const context = vm.createContext({ document, window, location: { hash: "" }, URLSearchParams, Intl, Date, wantedSource: source });
vm.runInContext(script, context);

const answers = vm.runInContext(
  `(() => {
    const oneUnit = (text) => text.replace(/(?<![\\d.,])([+−-]?1) pontos-base/g, "$1 ponto-base");
    const plain = (markup) => oneUnit(markup.replace(/<[^>]+>/g, "|").replace(/\\|+/g, "|"));
    // The site clears the same noise when it reads the computed columns.
    const clean = (rate) => (rate == null ? null : Number(rate.toFixed(8)));
    state.source = wantedSource;
    const { dates } = source();

    /** A day in the shape that the site reads. The approved page follows a bond by its maturity, so here the maturity is its key. */
    function instrumentsOf(day) {
      state.date = day;
      const [nominal, real, implied] = curves(day);
      const forwards = new Map(source().forwards[dayIndex(day)].map(([, end, rate]) => [end, rate]));
      const isOn = (points, key) => points.some((point) => point.symbol === key);
      const drawnOn = (key) => {
        if (isOn(nominal, key)) return "nominal";
        return isOn(real, key) ? "real" : null;
      };
      if (state.source === "di") {
        const inflation = source().inflation[dayIndex(day)];
        return raw(day).map(({ symbol, maturity, rate, contracts }) => ({
          key: symbol, maturity, rate, drawnOn: drawnOn(symbol), hasCoupons: false, contracts,
          impliedInflation: symbol.startsWith("DAP") ? clean(inflation[maturity]) : null,
          forwardRate: drawnOn(symbol) === "nominal" && symbol[3] === "F" ? clean(forwards.get(maturity)) : null,
        }));
      }
      const byKey = new Map();
      const add = (curve) => ({ maturity, rate, coupon }) => byKey.set(curve + ":" + maturity, {
        key: curve + ":" + maturity, maturity, rate, drawnOn: curve, hasCoupons: Boolean(coupon), contracts: null, impliedInflation: null,
        forwardRate: curve === "nominal" && !coupon ? clean(forwards.get(maturity)) : null,
      });
      nominal.forEach(add("nominal"));
      real.forEach(add("real"));
      for (const { maturity, rate, coupon } of implied) {
        const owner = byKey.get("nominal:" + maturity) ?? byKey.get("real:" + maturity);
        const undrawn = { key: "undrawn:" + maturity, maturity, rate: 0, drawnOn: null, hasCoupons: Boolean(coupon), contracts: null, forwardRate: null };
        if (owner) owner.impliedInflation = clean(rate);
        else byKey.set(undrawn.key, { ...undrawn, impliedInflation: clean(rate) });
      }
      return [...byKey.values()];
    }
    function curveDay(day) {
      const index = dayIndex(day);
      const terms = DATA.terms.map((years, position) => {
        const [nominal, real, implied] = source().constant[index][position].map(clean);
        return { years, date: source().term_dates[index][position], nominal, real, implied };
      });
      return { day, terms, instruments: instrumentsOf(day) };
    }

    const withoutReal = dates.filter((day) => source().constant[dayIndex(day)].every(([, real]) => real == null));
    const shownDays = [...new Set([dates[0], dates[1], dates[Math.floor(dates.length / 2)], withoutReal[0], withoutReal.at(-1), dates.at(-2), dates.at(-1)])].filter(Boolean).sort();
    const usedDays = new Set();
    const use = (day) => { if (day) usedDays.add(day); return day ?? null; };
    const cases = shownDays.map((day) => {
      state.date = use(day);
      const before = Object.fromEntries([1, 7, 30, 365].map((distance) => [distance, use(dates[dayIndex(backDay(distance))])]));
      const openings = Object.fromEntries([1, 7, 30, 365].map((distance) => { state.comparisons = [distance]; return [distance, oneUnit(openingReading())]; }));
      drawNumbers();
      const slopes = [[1, 2], [2, 5], [5, 10]].map(([near, far]) => [0, 1, 30, 365].map((distance) => points(slope(backDay(distance), near, far))));
      const table = DATA.terms.map((years) => [0, 1, 2].map((kind) => plain(rateCell(day, years, kind))));
      return { day, before, openings, figures: plain(element("numbers").innerHTML), slopes, table };
    });

    state.date = dates.at(-1);
    const followed = curves(state.date)[0].filter((point) => !point.coupon).at(-1);
    const quotes = dates.flatMap((day) => {
      const rows = state.source === "di" ? raw(day) : raw(day)[0];
      const point = rows.find((row) => row.maturity === followed.maturity && (state.source !== "di" || row.symbol === followed.symbol));
      return point ? [[day, point.rate, null, point.contracts ?? null]] : [];
    });
    const summaries = [["1M", 30], ["3M", 91], ["6M", 182], ["1A", 365]].map(([period, length]) => {
      const rates = new Map(quotes);
      summary("maturity", dates.filter((day) => day >= backDay(length)).map((day) => ({ maturity: day, rate: rates.get(day) ?? null })));
      return { period, text: plain(element("maturity").innerHTML) };
    });
    const days = Object.fromEntries([...usedDays].sort().map((day) => [day, curveDay(day)]));
    return JSON.stringify({ cases, days, publishedDays: dates, quotes, summaries });
  })()`,
  context,
);
const fixture = JSON.parse(answers);
// One line per part keeps the file readable in a review without the formatter.
const parts = Object.entries(fixture).map(([name, value]) => `${JSON.stringify(name)}:${JSON.stringify(value)}`);
fs.writeFileSync(destination, `{\n${parts.join(",\n")}\n}\n`);
console.log(`${fixture.cases.length} days and ${fixture.summaries.length} summaries exported from the approved page`);
