// The site's only data source: the snapshot `ofl publish` pushes after each gold run.
// It only needs an address that serves those files; the deployed site uses one inside the cluster.
import { parquetRead, parquetReadObjects, parquetScan, parquetMetadataAsync, type FileMetaData, type AsyncBuffer } from "hyparquet";
import { requestSnapshot, snapshotRangeBuffer } from "./snapshot-http";
import { compressors } from "hyparquet-compressors";
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { waitForOtherWork, type EquityColumns } from "../cruzeiro/domain/equity-rows";

import {
  isTreasuryQuoteSlice,
  isTreasuryFlowMart,
  parseTreasuryQuotes,
  parseTreasuryFlows,
  TREASURY_QUOTE_COLUMNS,
  TREASURY_FLOW_COLUMNS,
  latestTreasuryQuotes,
  isTreasuryBondDayMart,
  isTreasuryDaySlice,
  parseTreasuryBondDays,
  TREASURY_BOND_DAY_COLUMNS,
  treasuryQuoteDays,
  treasuryFlowIdentities,
} from "../cruzeiro/domain/treasury-rows";
import { isSiteSlice, matchingRows, type PublishedTable, type RowFilter } from "../cruzeiro/domain/published-table";
import { COPOM_DECISION_COLUMNS, isCopomDecisionMart, parseCopomDecisions, type CopomDecision } from "../cruzeiro/domain/copom-decision-rows";

export type Tier = "open" | "derived" | "private";

export type Mart = {
  name: string;
  path: string;
  redistribution: Tier;
  download: boolean;
  rows: number;
  bytes: number;
  sha256: string;
  columns: { name: string; type: string }[];
  date_column?: string;
  min_date?: string;
  max_date?: string;
  inputs: string[];
};

export type Manifest = {
  schema_version: number;
  run_id: string;
  generated_at: string;
  marts: Mart[];
  observations: { path: string; rows: number; series: number; bytes: number } | null;
  catalog: string;
  skipped: { name: string; reason: "private" | "missing" | "empty" }[];
};

export type Series = {
  key: string;
  name: string;
  domain: string;
  source: string;
  attribution?: { name: string; url: string; license?: string | null; condition: string };
  unit: string;
  frequency: string;
  redistribution: Tier;
  rows: number | null;
  first_date: string | null;
  last_date: string | null;
};

/** One time series as parallel arrays: epoch milliseconds and values. */
export type Line = { t: number[]; v: (number | null)[] };

export type Dashboard = {
  manifest: Manifest;
  series: Series[];
  baseUrl: string;
  macro: Record<"selic_target" | "ipca_12m" | "real_rate" | "debt_to_gdp", Line>;
  usdBrl: Line;
};

function baseUrl(): string {
  const url = process.env.SNAPSHOT_URL;
  if (!url) throw new Error("SNAPSHOT_URL is not set: point it at the bucket `ofl publish` writes to.");
  return url.replace(/\/+$/, "");
}

async function getJson<T>(path: string, signal?: AbortSignal): Promise<T> {
  const { bytes } = await requestSnapshot(`${baseUrl()}/${path}`, undefined, signal);
  return JSON.parse(new TextDecoder().decode(bytes)) as T;
}

/** Keep the last few answers, and share one that is still being read. A failed read is forgotten, so the next one tries again. */
function keepLast<Value>(limit: number) {
  const kept = new Map<string, Promise<Value>>();
  return (key: string, read: () => Promise<Value>): Promise<Value> => {
    const known = kept.get(key);
    if (known) return known;
    const answer = read();
    kept.set(key, answer);
    answer.catch(() => kept.delete(key));
    if (kept.size > limit) kept.delete(kept.keys().next().value!);
    return answer;
  };
}
// A published release never changes. The requests to the store wait for their turn, so a page of several days must not ask again for what its days share.
/** A larger file is read in ranges, so that the kept ones never take much memory. */
const LARGEST_KEPT_BYTES = 2_000_000;
/**
 * The rate pages read up to twelve small files of a release, about 2 MB of compressed bytes, and two releases are in use around a publication.
 * With the size limit above, the kept files never pass 48 MB.
 */
const KEPT_SMALL_FILES = 24;
const createReleaseFiles = () => ({
  releaseManifests: keepLast<Manifest>(4),
  fileFooters: keepLast<FileMetaData>(16),
  smallFiles: keepLast<ArrayBuffer>(KEPT_SMALL_FILES),
});
// Routes can be bundled apart, each with its own copy of this module, so what is kept lives on globalThis, as the request limiter does.
const processFiles = globalThis as typeof globalThis & { __oflReleaseFiles?: ReturnType<typeof createReleaseFiles> };
const { releaseManifests, fileFooters, smallFiles } = (processFiles.__oflReleaseFiles ??= createReleaseFiles());

/** The manifest of one release, which every reader shares. `latest.json` changes between releases, so it is never kept here. */
async function readManifest(path: string): Promise<Manifest> {
  return releaseManifests(path, () => getJson<Manifest>(path, AbortSignal.timeout(30_000)));
}

/** The footer of a published file, which says where each row group is. */
async function readFooter(mart: Mart, file: AsyncBuffer): Promise<FileMetaData> {
  return fileFooters(mart.path, () => parquetMetadataAsync(file, { initialFetchSize: 8 }));
}

/** Read a whole file. */
async function getRows(path: string, columns: string[]): Promise<Record<string, unknown>[]> {
  const { bytes } = await requestSnapshot(`${baseUrl()}/${path}`);
  return parquetReadObjects({ file: bytes, columns, compressors });
}

/** Read only the row groups that can hold a value. The rows of a small table come from its kept file. */
async function getMatchingRows(mart: Mart, columns: string[], filter: RowFilter): Promise<Record<string, unknown>[]> {
  const file = await sharedFile(mart);
  const metadata = await readFooter(mart, file);
  const scan = await parquetScan({ file: coalescedFile(file, metadata, columns), metadata, columns, compressors, pruningFilter: { [filter.column]: { $eq: filter.value } } });
  const rows: Record<string, unknown>[] = [];
  for (const range of scan.ranges) {
    const values = await scan.readColumn({ ...range, column: filter.column });
    const indexes = matchingRows(values, filter.value);
    if (!indexes.length) continue;
    const selected = indexes.map((): Record<string, unknown> => ({}));
    // Keep one row group in flight while independent columns share the network wait.
    await Promise.all(
      columns.map(async (column) => {
        const data = column === filter.column ? values : await scan.readColumn({ ...range, column });
        for (let index = 0; index < indexes.length; index++) selected[index][column] = data[indexes[index]];
      }),
    );
    rows.push(...selected);
  }
  return rows;
}

function toLine(rows: Record<string, unknown>[], dateColumn: string, valueColumn: string): Line {
  const line: Line = { t: [], v: [] };
  for (const row of rows) {
    const value = row[valueColumn];
    line.t.push((row[dateColumn] as Date).getTime());
    line.v.push(value == null ? null : Number(value));
  }
  return line;
}

export async function getDashboard(): Promise<Dashboard> {
  "use cache";
  // The snapshot changes once a day; ten minutes is how late the site may notice.
  cacheLife({ stale: 300, revalidate: 600, expire: 86400 });

  const latest = await getJson<{ manifest: string }>("latest.json");
  const manifest = await readManifest(latest.manifest);
  const mart = (name: string) => {
    const found = manifest.marts.find((m) => m.name === name);
    if (!found) throw new Error(`snapshot ${manifest.run_id} has no ${name}`);
    return found.path;
  };

  const [catalog, real, macro, fx] = await Promise.all([
    getJson<{ series: Series[] }>(manifest.catalog),
    getRows(mart("mart_real_interest"), ["month", "selic_target", "ipca_accum_12m", "real_interest_rate"]),
    getRows(mart("mart_macro_dashboard"), ["month", "debt_to_gdp_pct"]),
    getRows(mart("mart_fx"), ["series_id", "date", "rate"]),
  ]);

  return {
    manifest,
    series: catalog.series,
    baseUrl: baseUrl(),
    macro: {
      selic_target: toLine(real, "month", "selic_target"),
      ipca_12m: toLine(real, "month", "ipca_accum_12m"),
      real_rate: toLine(real, "month", "real_interest_rate"),
      debt_to_gdp: toLine(macro, "month", "debt_to_gdp_pct"),
    },
    usdBrl: toLine(
      fx.filter((row) => row.series_id === "usd_brl"),
      "date",
      "rate",
    ),
  };
}

// How old the newest observation may be before a series counts as late. A monthly figure
// is dated the first of its month and released six weeks or more after the month ends,
// so the newest one is routinely over three months old just before the next release.
const MAX_AGE_DAYS: Record<string, number> = { daily: 7, weekly: 21, monthly: 110, quarterly: 200, annual: 500 };

export type Status = "fresh" | "late" | "listed only" | "withheld" | "no data";

/** Where a series stands in this snapshot: its licence tier first, then how recent it is. */
export function status(series: Series, asOf: string): Status {
  if (series.redistribution === "private") return "withheld";
  if (series.redistribution === "derived") return "listed only";
  if (!series.last_date) return "no data";
  const ageDays = (Date.parse(asOf) - Date.parse(series.last_date)) / 86_400_000;
  return ageDays <= (MAX_AGE_DAYS[series.frequency] ?? 75) ? "fresh" : "late";
}

/** Source attribution and reuse conditions carried by the public catalog. */
export type Attribution = {
  name: string;
  url: string;
  license: string | null;
  license_url: string | null;
  condition: string;
};
/** Catalog series with its verified public terms. */
export type PublicSeries = Series & { attribution?: Attribution };
/** Public observations grouped by series; retained exclusively on the server. */
export type PublicSnapshot = {
  manifest: Manifest;
  catalog: PublicSeries[];
  observations: Record<string, { date: string; value: number | null }[]>;
  tables: Record<string, Record<string, unknown>[]>;
};

/** The catalog of the current release and whether it carries the real-interest table. Small: it never downloads observations. */
export type CatalogIndex = { catalog: PublicSeries[]; generatedAt: string; hasRealInterest: boolean };

/** What the root layout shows is read from the catalog alone, cached apart from the observations. */
export async function getCatalogIndex(): Promise<CatalogIndex> {
  await connection();
  return readCatalogIndex();
}

async function readCatalogIndex(): Promise<CatalogIndex> {
  "use cache";
  cacheLife("snapshot");

  const deadline = AbortSignal.timeout(30_000);
  const latest = await getJson<{ manifest: string }>("latest.json", deadline);
  const manifest = await readManifest(latest.manifest);
  const catalog = await getJson<{ series: PublicSeries[] }>(manifest.catalog, deadline);
  const hasRealInterest = manifest.marts.some((mart) => mart.name === "mart_real_interest" && mart.redistribution === "open" && mart.download);
  return { catalog: catalog.series, generatedAt: manifest.generated_at, hasRealInterest };
}

const OBSERVATIONS_PER_TURN = 5000;

/** The manifest path `latest.json` names right now. */
export async function getLatestManifestPath(): Promise<string> {
  const latest = await getJson<{ manifest: string }>("latest.json", AbortSignal.timeout(30_000));
  return latest.manifest;
}

/** The real-interest table of a manifest when it is open and downloadable, which is the only shape the site reads. */
export function findOpenRealInterest(manifest: Manifest): Mart | undefined {
  return manifest.marts.find((mart) => mart.name === "mart_real_interest" && mart.redistribution === "open" && mart.download);
}

/** The rows of the real-interest table, all its columns. A failed download throws; the caller decides what a missing table means. */
export async function readRealInterest(mart: Mart): Promise<Record<string, unknown>[]> {
  return getRows(
    mart.path,
    mart.columns.map((column) => column.name),
  );
}

/** The parsed observations of one release. Not cached on its own: the caller caches what it builds from them. */
export async function readReleaseObservations(manifestPath: string): Promise<Omit<PublicSnapshot, "tables">> {
  const deadline = AbortSignal.timeout(30_000);
  const manifest = await readManifest(manifestPath);
  const catalog = await getJson<{ series: PublicSeries[] }>(manifest.catalog, deadline);
  if (!manifest.observations) throw new Error("The snapshot has no public observations.");
  const rows = await getColumnArrays(manifest.observations.path, ["series_id", "date", "value"]);
  const observations: PublicSnapshot["observations"] = {};
  // Building the observations is a long synchronous loop, so it yields now and then to keep health checks answering.
  for (let index = 0; index < rows.series_id.length; index++) {
    if (index % OBSERVATIONS_PER_TURN === 0) await waitForOtherWork();
    const key = String(rows.series_id[index]);
    const value = rows.value[index] == null ? null : Number(rows.value[index]);
    const date = (rows.date[index] as Date).toISOString().slice(0, 10);
    (observations[key] ??= []).push({ date, value: value !== null && Number.isFinite(value) ? value : null });
  }
  for (const values of Object.values(observations)) values.sort((first, second) => first.date.localeCompare(second.date));
  return { manifest, catalog: catalog.series, observations };
}

const EQUITY_COLUMNS = ["symbol", "date", "open", "high", "low", "close", "volume"];

/**
 * Whether a manifest entry is the non-commercial site slice of the B3 daily prices: derived, no download, built only from b3_cotahist.
 * This is the opposite of mart_real_interest, which the site reads only when it is open and downloadable.
 * Any other shape of this table is not meant for the public pages, so it is ignored.
 */
export function isEquitySlice(mart: Mart): boolean {
  return isSiteSlice(mart, "mart_equity_daily", "b3_cotahist");
}

/**
 * Daily B3 prices from the public release, or null while the release does not carry the site slice.
 * Only the seven columns above are read; nothing else in the table ever reaches a page.
 */
export async function readEquityRelease(manifestPath: string): Promise<EquityColumns | null> {
  const manifest = await readManifest(manifestPath);
  const mart = manifest.marts.find(isEquitySlice);
  return mart ? getColumns(mart.path) : null;
}

/** Read the named columns of a Parquet file as parallel arrays, never building one object per row. */
async function getColumnArrays(path: string, columns: string[], mart?: Mart): Promise<Record<string, unknown[]>> {
  let file: AsyncBuffer;
  if (mart) {
    file = await sharedFile(mart);
  } else {
    const { bytes } = await requestSnapshot(`${baseUrl()}/${path}`);
    file = bytes;
  }
  const metadata = mart ? await readFooter(mart, file) : undefined;
  const chunks: Record<string, { rowStart: number; values: ArrayLike<unknown> }[]> = {};
  await parquetRead({
    file: metadata ? coalescedFile(file, metadata, columns) : file,
    metadata,
    columns,
    compressors,
    onChunk: ({ columnName, columnData, rowStart }) => {
      (chunks[columnName] ??= []).push({ rowStart, values: columnData });
    },
  });
  return Object.fromEntries(columns.map((name) => [name, (chunks[name] ?? []).sort((first, second) => first.rowStart - second.rowStart).flatMap((chunk) => Array.from(chunk.values))]));
}

/** Read the seven price columns. */
async function getColumns(path: string): Promise<EquityColumns> {
  const whole = await getColumnArrays(path, EQUITY_COLUMNS);
  const numbers = (name: string) => whole[name].map(Number);
  return {
    symbol: whole.symbol.map(String),
    date: whole.date.map((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : String(value).slice(0, 10))),
    open: numbers("open"),
    high: numbers("high"),
    low: numbers("low"),
    close: numbers("close"),
    volume: numbers("volume"),
  };
}

function martFile(mart: Mart): AsyncBuffer {
  return snapshotRangeBuffer(`${baseUrl()}/${mart.path}`, mart.bytes);
}

/**
 * The file of a table from which a page reads many days and histories. One request brings it whole, and every later read of it asks for nothing.
 * In ranges, each day would be another request, and those wait for their turn.
 */
async function sharedFile(mart: Mart): Promise<AsyncBuffer> {
  if (mart.bytes > LARGEST_KEPT_BYTES) return martFile(mart);
  return smallFiles(mart.path, async () => (await requestSnapshot(`${baseUrl()}/${mart.path}`)).bytes);
}

function coalescedFile(file: AsyncBuffer, metadata: FileMetaData, columns: string[]): AsyncBuffer {
  const spans = metadata.row_groups.map((group) => {
    const chunks = group.columns.flatMap(({ meta_data: column }) => {
      if (!column || !columns.includes(column.path_in_schema[0])) return [];
      const start = Number(column.dictionary_page_offset ?? column.data_page_offset);
      return [{ start, end: start + Number(column.total_compressed_size) }];
    });
    return { start: Math.min(...chunks.map((chunk) => chunk.start)), end: Math.max(...chunks.map((chunk) => chunk.end)) };
  });
  return {
    byteLength: file.byteLength,
    async slice(start, end = file.byteLength) {
      const span = spans.find((span) => start >= span.start && end <= span.end);
      if (!span) return file.slice(start, end);
      // One request covers the selected column chunks of this group; sibling columns reuse it.
      const bytes = await file.slice(span.start, span.end);
      return bytes.slice(start - span.start, end - span.start);
    },
  };
}

/** Read a small bond index and the current curve, without retaining quote or flow histories. */
export async function readTreasurySummary(manifestPath: string) {
  const manifest = await readManifest(manifestPath);
  const quotes = manifest.marts.find(isTreasuryQuoteSlice);
  const flows = manifest.marts.find(isTreasuryFlowMart);
  const quoteColumns = quotes && (await getColumnArrays(quotes.path, ["date", "bond", "bond_type", "bond_key", "source"], quotes));
  const quoteIndex = quoteColumns ? latestTreasuryQuotes(quoteColumns) : [];
  const latestDate = quoteIndex.reduce((latest, quote) => (quote.date > latest ? quote.date : latest), "");
  const currentQuotes = quotes && latestDate ? parseTreasuryQuotes(await getMatchingRows(quotes, TREASURY_QUOTE_COLUMNS, { column: "date", value: new Date(latestDate) })) : [];
  const flowIndex = flows ? treasuryFlowIdentities(await getColumnArrays(flows.path, ["bond_key", "bond_type"], flows)) : [];
  // Before the first day of the bond mart, the published prices count one business day less, so that part of the source has no terms.
  const firstDay = manifest.marts.find(isTreasuryBondDayMart)?.min_date;
  const quoteDays = quoteColumns ? treasuryQuoteDays(quoteColumns, firstDay) : [];
  return { generatedAt: manifest.generated_at, latestDate, quoteDays, quotes: [...quoteIndex, ...currentQuotes], flows: flowIndex, currentQuotes };
}

/** Read only one bond's quotes and retail flows from an immutable release. */
export async function readTreasuryRelease(manifestPath: string, bondKey: string) {
  const manifest = await readManifest(manifestPath);
  const quotes = manifest.marts.find(isTreasuryQuoteSlice);
  const flows = manifest.marts.find(isTreasuryFlowMart);
  const filter: RowFilter = { column: "bond_key", value: bondKey };
  const [quoteRows, flowRows] = await Promise.all([
    quotes ? getMatchingRows(quotes, TREASURY_QUOTE_COLUMNS, filter).then(parseTreasuryQuotes) : [],
    flows ? getMatchingRows(flows, TREASURY_FLOW_COLUMNS, filter).then(parseTreasuryFlows) : [],
  ]);
  return { generatedAt: manifest.generated_at, quotes: quoteRows, flows: flowRows };
}

/**
 * Read every bond of one trade date. A release from before the bond mart has the quotes alone.
 * The slice in the order of its days has the day in one or two row groups. An older release has only the one by bond, which is read almost whole.
 */
export async function readTreasuryDay(manifestPath: string, day: string) {
  const manifest = await readManifest(manifestPath);
  const quotes = manifest.marts.find(isTreasuryDaySlice) ?? manifest.marts.find(isTreasuryQuoteSlice);
  const bondDays = manifest.marts.find(isTreasuryBondDayMart);
  const date = new Date(day);
  const [quoteRows, bondDayRows] = await Promise.all([
    quotes ? getMatchingRows(quotes, TREASURY_QUOTE_COLUMNS, { column: "date", value: date }).then(parseTreasuryQuotes) : [],
    bondDays ? getMatchingRows(bondDays, TREASURY_BOND_DAY_COLUMNS, { column: "trade_date", value: date }).then(parseTreasuryBondDays) : [],
  ]);
  return { quotes: quoteRows, bondDays: bondDayRows };
}

/** Read a published table, whole or only the rows with one value, or nothing from a release that does not carry it with its licence. */
export async function readPublishedTable<Row>(manifestPath: string, table: PublishedTable<Row>, filter?: RowFilter): Promise<Row[]> {
  const manifest = await readManifest(manifestPath);
  const mart = manifest.marts.find(table.isPublished);
  if (!mart) return [];
  const { columns } = table;
  if (filter) return table.parse(await getMatchingRows(mart, columns, filter));
  return table.parse(await parquetReadObjects({ file: await sharedFile(mart), columns, compressors }));
}

const COPOM_DECISION_TABLE: PublishedTable<CopomDecision> = { isPublished: isCopomDecisionMart, columns: COPOM_DECISION_COLUMNS, parse: parseCopomDecisions };

/** Read the Copom decisions, a table of a few dozen rows. A release from before it has none. */
export async function readCopomDecisions(manifestPath: string): Promise<CopomDecision[]> {
  return readPublishedTable(manifestPath, COPOM_DECISION_TABLE);
}
