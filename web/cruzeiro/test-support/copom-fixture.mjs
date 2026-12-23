/*
 * Usage: bun copom-fixture.mjs APPROVED_COPOM_HTML OUTPUT_FILE [made-up|approved]
 *
 * Runs the functions of the approved Copom page and writes the rows that the site reads with the answers of the page.
 * The file of the repository comes from made-up rows. The page's own rows have B3's data, which may not be redistributed,
 * so "approved" is refused for a file inside any git repository: keep it in a scratch folder.
 */
import fs from "node:fs";
import vm from "node:vm";
import { madeUpCopom } from "./made-up-copom.mjs";
import { refuseRepository } from "./private-rows.mjs";

const [page, destination, source = "made-up"] = process.argv.slice(2);

if (!["made-up", "approved"].includes(source)) throw new Error(`Unknown rows: ${source}`);
if (source === "approved") refuseRepository(destination);
const html = fs.readFileSync(page, "utf8");
const approvedRows = html.match(/<script type="application\/json" id="curve-data">(.*?)<\/script>/s)[1];
// The page draws itself in its last line. Here its functions are called one by one.
const script = html
  .slice(html.indexOf("const DATA = JSON.parse("))
  .split("</script>")[0]
  .replace(/applyCopomAddress\(\);\s*$/, "");

/** The page writes its texts into elements. These keep the last text and accept everything else. */
const elements = new Map();
function fakeElement() {
  const attributes = { textContent: "", innerHTML: "", hidden: false, value: "", style: {}, dataset: {}, classList: { add() {}, remove() {}, toggle() {} }, children: [], previousElementSibling: {} };
  const known = {
    append() {},
    prepend() {},
    replaceChildren() {},
    insertAdjacentHTML() {},
    setAttribute() {},
    addEventListener() {},
    getClientRects: () => [],
    querySelectorAll: () => [],
    querySelector: () => fakeElement(),
  };
  return Object.assign(attributes, known);
}
function elementById(id) {
  if (!elements.has(id)) elements.set(id, fakeElement());
  return elements.get(id);
}
elementById("curve-data").textContent = source === "approved" ? approvedRows : JSON.stringify(madeUpCopom());
const document = {
  getElementById: elementById,
  querySelector: () => fakeElement(),
  querySelectorAll: () => [],
  createElement: fakeElement,
  createElementNS: fakeElement,
  fonts: { ready: new Promise(() => {}) },
};
const window = { addEventListener() {}, innerWidth: 1440 };
const context = vm.createContext({ document, window, innerWidth: 1440, location: { hash: "" }, URLSearchParams, Intl, Date });
vm.runInContext(script, context);

const answers = vm.runInContext(
  `(() => {
    // Only the words above the charts are compared here, so nothing is drawn.
    dailyChart = () => {};
    legend = () => {};
    const oneUnit = (text) => text
      .replace(/(?<![\\d.,])([+−-]?1) pontos-base/g, "$1 ponto-base")
      .replace(/(?<![\\d.,])1 contratos/g, "1 contrato")
      .replace("Em 1 dias.", "Em 1 dia.")
      .replace("percentuais}", "percentuais");
    const cells = (markup) => oneUnit(markup.replace(/<[^>]+>/g, "|").replace(/\\s*\\|[\\s|]*/g, "|"));
    const words = (markup) => oneUnit(markup.replace(/<[^>]+>/g, " ").replace(/\\s+/g, " ").trim());
    const nextDay = (day) => new Date(time(day) + 86400000).toISOString().slice(0, 10);
    const strikeChange = (strike) => (Number(strike) - 100000) / 10;

    /** A day in the shape that the site reads. A price of zero is a price there. */
    function dayRows(snapshot) {
      const survey = copomSurvey(snapshot);
      const outlooks = DATA.meetings.filter(({ date }) => date && date >= snapshot.date).map(({ key, date }) => {
        const { total = null, groups = [], traded = 0 } = snapshot.options[key] ?? {};
        const di = snapshot.di[key] ?? null;
        const [cut, keep, hike] = total == null ? [null, null, null] : groups;
        const diMissing = snapshot.error == null ? "no_usable_contract" : "past_last_contract";
        return { meeting: key, date, di, diMissing: di == null ? diMissing : null, cut, keep, hike, total, contracts: traded, chanceMissing: total == null ? "no_options" : null };
      });
      const prices = Object.entries(snapshot.options).flatMap(([meeting, { prices, zeroStrikes }]) => [
        ...Object.entries(prices).map(([change, price]) => ({ meeting, change: Number(change), price })),
        ...zeroStrikes.map((strike) => ({ meeting, change: strikeChange(strike), price: 0 })),
      ]);
      const forecasts = Object.entries(survey).map(([meeting, { median, low, high }]) => ({ meeting, date: meetingInfo(meeting)?.date ?? null, median, lowest: low, highest: high }));
      return { day: snapshot.date, surveyDay: snapshot.surveyDate, forecasts, outlooks, prices, largestFitError: snapshot.error };
    }

    function answersOn(day) {
      Object.assign(copomState, { day, view: "one", kind: "focus", comparisons: [7, 30], pinned: [], meeting: "R8/2027", chance: "", compare: 30 });
      const comparisons = Object.fromEntries([7, 30].map((distance) => {
        copomState.compare = distance;
        copomNumbers();
        renderCopomChances();
        return [distance, { opening: oneUnit(element("reading").textContent), chances: cells(element("chance-cards").innerHTML) }];
      }));
      const figures = cells(element("numbers").innerHTML);
      copomMeetingTable();
      const table = cells(element("meeting-table").innerHTML.split("<tbody>")[1]);
      copomState.view = "many";
      const compared = Object.fromEntries(["focus", "di"].map((kind) => {
        copomState.kind = kind;
        copomMeetingTable();
        return [kind, { days: copomDates(), table: cells(element("meeting-table").innerHTML.split("<tbody>")[1]) }];
      }));
      copomState.view = "one";
      copomPast();
      const eves = { summary: element("past-summary").textContent, table: cells(element("past-table").innerHTML.split("<tbody>")[1]) };
      const meeting = futureMeetings().find(({ key }) => key === "R8/2027").key;
      const history = Object.fromEntries([["1M", 30], ["3M", 91], ["6M", 182], ["1A", 365]].map(([period, length]) => {
        Object.assign(copomState, { period: length, meeting });
        drawMeetingHistory();
        return [period, words(element("meeting-summary").innerHTML)];
      }));
      const before = Object.fromEntries([7, 30].map((distance) => [distance, copomSnapshot(copomBack(distance))?.date ?? null]));
      return { day, before, comparisons, figures, table, compared, eves, history };
    }

    const meetingAt = (date) => DATA.meetings.find((meeting) => meeting.date === date);
    const decisions = DATA.events.map(([date, rate, change]) => ({
      meeting: meetingAt(date).key, meeting_date: date, effective_date: nextDay(date), selic_target: rate, previous_target: Number((rate - change / 100).toFixed(4)), in_force_since: nextDay(date),
    }));
    const eves = DATA.past.map(({ date, rate, change, survey, option }) => ({
      meeting: meetingAt(date).key, date, target: rate, change, median: survey, chance: option, chanceMissing: option == null ? "no_price_for_decision" : null,
    }));
    const headline = DATA.surveyDates.filter((day) => DATA.surveys[day]["R8/2027"]).map((day) => {
      const { median, low, high } = DATA.surveys[day]["R8/2027"];
      return { surveyDay: day, publishedDay: day, median, lowest: low, highest: high };
    });
    return JSON.stringify({
      publishedDays: DATA.dates,
      decisions,
      eves,
      headline,
      days: Object.fromEntries(DATA.snapshots.map((snapshot) => [snapshot.date, dayRows(snapshot)])),
      cases: DATA.dates.map(answersOn),
    });
  })()`,
  context,
);
const fixture = JSON.parse(answers);
// One line per part keeps the file readable in a review without the formatter.
const parts = Object.entries(fixture).map(([name, value]) => `${JSON.stringify(name)}:${JSON.stringify(value)}`);
fs.writeFileSync(destination, `{\n${parts.join(",\n")}\n}\n`);
console.log(`${fixture.cases.length} days exported from the approved page`);
