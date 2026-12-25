import { mkdtempSync, mkdirSync, writeFileSync, statSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parquetWriteBuffer } from "hyparquet-writer";

const PREFIX = "snapshots/invented";
const DAY = 86400000;
const integerColumns = new Set(["term_years", "business_days", "change", "respondents"]);
const dateColumns = new Set(["date", "trade_date", "maturity", "expiry", "first_quote_date", "term_date", "meeting_date", "effective_date", "in_force_since", "survey_date", "published_date"]);
const textColumns = new Set(["di_missing", "chance_missing"]);
const iso = (day) => day.toISOString().slice(0, 10);
const addDays = (day, count) => new Date(day.getTime() + count * DAY);
const rate = (index, identity) => (800 + ((index * (identity + 3) + identity * 13 + 37) % 101)) / 100;

function weekdays(first, count) {
  const days = [];
  for (let day = first; days.length < count; day = addDays(day, 1)) {
    if (day.getUTCDay() !== 0 && day.getUTCDay() !== 6) days.push(day);
  }
  return days;
}

function bonds() {
  const families = [
    ["NTN-B Principal", "ipca_plus", "IPCA+"],
    ["LTN", "prefixado", "Prefixado"],
    ["LFT", "selic", "Selic"],
  ];
  return Array.from({ length: 73 }, (_, index) => {
    const [family, kind, label] = families[index % 3];
    const maturity = new Date(Date.UTC(2028 + Math.floor(index / 3), index % 2 ? 4 : 7, 15));
    return { key: `${family}:${iso(maturity)}`, kind, label: `Tesouro ${label}`, maturity };
  });
}

function treasury(days) {
  const quotes = [];
  const daily = [];
  const identities = bonds();
  days.forEach((day, index) => {
    identities.forEach(({ key, kind, label, maturity }, identity) => {
      // Listings and periodic gaps are independent of market calendars.
      if (identity > 3 && (index < identity * 5 || (index + identity) % 5 === 0)) return;
      const value = rate(index, identity);
      quotes.push({ date: day, bond: label, maturity, years_to_maturity: 5, yield: value, buy_rate: value, sell_price: 800 + value, bond_type: kind, bond_key: key, source: "tesouro_direto" });
      daily.push({
        trade_date: day,
        bond_key: key,
        maturity,
        business_days: 1260,
        rate: value,
        drawn_on_curve: kind === "ipca_plus" ? "real" : "nominal",
        implied_inflation: identity % 9 === 0 ? null : value / 2 + 0.123456789,
        forward_rate: value,
        first_quote_date: days[0],
      });
    });
  });
  return { quotes, daily };
}

function terms(days) {
  return days.flatMap((day, index) =>
    [1, 2, 3, 4, 5, 7, 10].map((term) => ({
      trade_date: day,
      term_years: term,
      term_date: addDays(day, 365 * term),
      nominal_rate: term >= 5 && index < Math.floor(days.length / 3) ? null : rate(index, term) + 0.000123456789,
      real_rate: term >= 5 && index < Math.floor(days.length / 8) ? null : Math.round((rate(index, term) - 3) * 100) / 100 + 0.000234567891,
      implied_inflation: term >= 5 && index < Math.floor((days.length * 4) / 10) ? null : rate(index, term + 7) / 2 + 0.000345678912,
    })),
  );
}

function futures(days) {
  return days.flatMap((day, index) =>
    Array.from({ length: 86 }, (_, identity) => {
      if ((identity + index) % 4 === 0) return null;
      const month = Math.floor(identity / 2);
      const expiry = weekdays(new Date(Date.UTC(2027 + Math.floor(month / 12), month % 12, 1)), 1)[0];
      return {
        trade_date: day,
        symbol: `${identity % 2 === 0 ? "DI1" : "DAP"}${"FGHJKMNQUVXZ"[month % 12]}${String(expiry.getUTCFullYear() % 100).padStart(2, "0")}`,
        expiry,
        business_days: 1260 + identity,
        rate: rate(index, identity),
        contracts_traded: 12000,
        drawn_on_curve: identity % 2 === 0 ? "nominal" : "real",
        implied_inflation: identity % 11 === 0 ? null : rate(index, identity + 7) / 2 + 0.000345678912,
        forward_rate: rate(index, identity),
      };
    }).filter(Boolean),
  );
}

function meetings(days) {
  return Array.from({ length: 56 }, (_, index) => {
    const meetingDay = addDays(days[0], -360 + index * 45);
    const effective = addDays(meetingDay, 1);
    return {
      meeting: `R${(index % 8) + 1}/${meetingDay.getUTCFullYear()}`,
      meeting_date: meetingDay,
      effective_date: effective,
      selic_target: 8 + (index % 5) / 4,
      previous_target: 8 + ((index + 4) % 5) / 4,
      in_force_since: effective,
    };
  });
}

function copomTables(days, futureDays, decisions) {
  const surveys = [];
  const outlooks = [];
  const prices = [];
  futureDays.forEach((day, index) => {
    for (let offset = 0; offset < 12; offset++) {
      const meetingDay = addDays(days.at(-1), 30 + offset * 45);
      const meeting = `R${(offset % 8) + 1}/${meetingDay.getUTCFullYear()}`;
      const value = rate(index, offset);
      surveys.push({ survey_date: day, published_date: addDays(day, 7), meeting, meeting_date: meetingDay, median: value, minimum: value - 1, maximum: value + 1, respondents: 100 });
      outlooks.push({
        trade_date: day,
        meeting,
        meeting_date: meetingDay,
        di_rate: value,
        di_missing: null,
        largest_fit_error: 0.5,
        cut: 20,
        keep: 70,
        hike: 10,
        total: 100,
        contracts_traded: 12000,
        chance_missing: null,
      });
      for (let change = -100; change < 125; change += 25) prices.push({ trade_date: day, meeting, change, price: 20 + change / 100 });
    }
  });
  return {
    mart_copom_decisions: decisions,
    mart_copom_survey: surveys,
    mart_copom_meeting_daily: outlooks,
    mart_copom_option_prices: prices,
    mart_copom_decision_eve: decisions.map((row) => ({ meeting: row.meeting, trade_date: addDays(row.meeting_date, -1), chance: 70, chance_missing: null })),
  };
}

function columnType(name, values) {
  if (name === "contracts_traded") return "INT64";
  if (dateColumns.has(name) || integerColumns.has(name)) return "INT32";
  if (textColumns.has(name) || typeof values.find((value) => value !== null) === "string") return "STRING";
  return "DOUBLE";
}

function tableInputs(name) {
  if (name.startsWith("mart_rate_futures")) return ["b3_deriv_quotes"];
  if (name === "mart_copom_decisions") return ["selic_meta"];
  if (name === "mart_copom_survey") return ["focus_selic_por_reuniao"];
  if (!name.startsWith("mart_copom_")) return ["tesouro_direto"];
  const inputs = ["b3_deriv_quotes"];
  if (name !== "mart_copom_option_prices") inputs.push("selic_meta", "over");
  if (name === "mart_copom_decision_eve") inputs.push("focus_selic_por_reuniao");
  return inputs;
}

function writeTable(root, name, rows) {
  const columnData = Object.keys(rows[0]).map((column) => {
    const values = rows.map((row) => (column === "contracts_traded" ? BigInt(row[column]) : row[column]));
    const data = dateColumns.has(column) ? values.map((value) => value.getTime() / DAY) : values;
    return { name: column, data, type: columnType(column, values) };
  });
  const schema = [
    { name: "root", num_children: columnData.length },
    ...columnData.map((column) => {
      if (dateColumns.has(column.name)) return { name: column.name, type: "INT32", converted_type: "DATE", repetition_type: "OPTIONAL" };
      if (column.type === "STRING") return { name: column.name, type: "BYTE_ARRAY", converted_type: "UTF8", repetition_type: "OPTIONAL" };
      return { name: column.name, type: column.type, repetition_type: "OPTIONAL" };
    }),
  ];
  const relative = `${PREFIX}/${name}.parquet`;
  writeFileSync(path.join(root, relative), Buffer.from(parquetWriteBuffer({ columnData: columnData.map(({ name, data }) => ({ name, data })), schema, rowGroupSize: 8192, statistics: true })));
  const open = ["mart_treasury_bond_daily", "mart_treasury_curve_terms", "mart_copom_decisions", "mart_copom_survey"].includes(name);
  const entry = {
    name,
    path: relative,
    rows: rows.length,
    bytes: statSync(path.join(root, relative)).size,
    sha256: "",
    redistribution: open ? "open" : "derived",
    download: open,
    inputs: tableInputs(name),
    columns: columnData.map((column) => ({ name: column.name, type: column.type })),
  };
  if (rows[0].trade_date) entry.min_date = iso(rows.reduce((first, row) => (row.trade_date < first ? row.trade_date : first), rows[0].trade_date));
  return entry;
}

function coverageOf(tables) {
  const coverage = {};
  for (const [name, rows] of Object.entries(tables)) {
    const column = rows[0].trade_date ? "trade_date" : "date";
    if (!rows[0][column]) continue;
    const dates = [...new Set(rows.map((row) => iso(row[column])))].sort();
    const identity = ["bond_key", "symbol"].find((key) => key in rows[0]);
    coverage[name] = {
      rows: rows.length,
      days: dates.length,
      identities: identity ? new Set(rows.map((row) => row[identity])).size : null,
      oldDay: dates[Math.floor((dates.length * 3) / 4)],
      pinned: [1, 2, 4, 6].map((part) => dates[Math.floor((dates.length * part) / 10)]),
    };
  }
  return coverage;
}

function writeRelease(directory, days, tables, decisions) {
  mkdirSync(path.join(directory, PREFIX), { recursive: true });
  const marts = Object.entries(tables).map(([name, rows]) => writeTable(directory, name, rows));
  const observations = writeTable(
    directory,
    "observations",
    decisions.map((row) => ({ series_id: "selic_meta", date: row.effective_date, value: row.selic_target })),
  );
  const catalog = {
    schema_version: 1,
    series: [
      {
        key: "selic_meta",
        name: "Invented target",
        domain: "interest",
        source: "bacen_sgs",
        unit: "percent",
        frequency: "daily",
        redistribution: "open",
        rows: decisions.length,
        first_date: iso(days[0]),
        last_date: iso(days.at(-1)),
        attribution: { name: "Invented", url: "https://example.com", license: null, license_url: null, condition: "Invented test data" },
      },
    ],
  };
  const manifest = { schema_version: 1, run_id: "invented", generated_at: `${iso(days.at(-1))}T12:00:00+00:00`, catalog: `${PREFIX}/series.json`, observations, marts, skipped: [] };
  for (const [target, content] of [
    ["latest.json", { manifest: `${PREFIX}/manifest.json` }],
    [`${PREFIX}/manifest.json`, manifest],
    [`${PREFIX}/series.json`, catalog],
  ]) {
    writeFileSync(path.join(directory, target), JSON.stringify(content));
  }
}

/** Invent a release once per caller run; the caller must dispose it after its last reader exits. */
export function buildRateWeightRelease() {
  const directory = mkdtempSync(path.join(tmpdir(), "rate-weight-"));
  const dispose = () => rmSync(directory, { recursive: true, force: true });
  try {
    const days = weekdays(new Date("2022-03-10T00:00:00Z"), 1250);
    const futureDays = days.slice(-248);
    const { quotes, daily } = treasury(days);
    const decisions = meetings(days);
    const compare = (left, right) => (left < right ? -1 : Number(left > right));
    const tables = {
      mart_yield_curve: [...quotes].sort((left, right) => compare(left.bond_key, right.bond_key) || left.date - right.date),
      mart_yield_curve_by_day: [...quotes].sort((left, right) => left.date - right.date || compare(left.bond_key, right.bond_key)),
      mart_treasury_bond_daily: daily,
      mart_treasury_curve_terms: terms(days),
      mart_rate_futures_daily: futures(futureDays),
      mart_rate_futures_curve_terms: terms(futureDays),
      ...copomTables(days, futureDays, decisions),
    };
    writeRelease(directory, days, tables, decisions);
    return { directory, coverage: coverageOf(tables), dispose };
  } catch (error) {
    dispose();
    throw error;
  }
}
