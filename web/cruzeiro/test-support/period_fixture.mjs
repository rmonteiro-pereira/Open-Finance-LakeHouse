/*
 * Usage: bun period_fixture.mjs MOCK_SOURCE OUTPUT_FILE [all]
 *
 * Without "all" it writes the small file kept in the repository: five series that we publish, since 2023.
 * "all" writes every example series for a check on this machine. Never commit that file: this repository is
 * public, and it holds series whose owners have not allowed us to publish them.
 */
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";

const [source, destination, scope] = process.argv.slice(2);
const COMMITTED = ["selic_meta", "usd_brl", "divida_pib", "ibc_br", "ipca"];
const html = fs.readFileSync(path.join(source, "CANDIDATE-cruzeiro.html"), "utf8");
const payload = html.match(/<script id="data" type="application\/json">(.*?)<\/script>/s)[1];
const context = vm.createContext({ Intl, Date, document: { getElementById: () => ({ textContent: payload }) } });
vm.runInContext(fs.readFileSync(path.join(source, "data.js"), "utf8"), context);
context.committed = scope === "all" ? null : COMMITTED;
const fixture = vm.runInContext(
  `if (committed) for (const key of committed) if (SERIES[key]) SERIES[key].rows = SERIES[key].rows.filter(([date]) => date >= "2023-01-01");
Object.keys(SERIES).filter((key) => !committed || committed.includes(key)).map((key) => ({
  key,
  rows: SERIES[key].rows,
  windows: ['Tudo', '2A', '1A', '6M'].map((period) => {
    const rows = periodRows(key, period);
    const monthly = periodMonthlyRows(key, period);
    return {
      period, start: periodBounds(key, period).start, startIndex: SERIES[key].rows.indexOf(rows[0]), count: rows.length,
      ...periodExtrema(key, period),
      changes: monthly.slice(1).map((row, index) => [row[0], row[1] - monthly[index][1]])
    };
  })
}))`,
  context,
);
fs.writeFileSync(destination, "[\n" + fixture.map((item) => JSON.stringify(item)).join(",\n") + "\n]\n");
console.log(fixture.length * 4, "windows exported from mock functions");
