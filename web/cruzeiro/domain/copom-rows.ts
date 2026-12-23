import { z } from "zod";
import type { Forecast, MeetingOutlook, OptionPrice } from "./copom-day";
import { isOpenMart, isSiteSlice, publishedDate, type PublishedTable } from "./published-table";
import { computedRate } from "./rate-curve-rows";

/** The name of a meeting in the Focus survey, which every table uses. */
const meetingKey = z.string().regex(/^R\d+\/\d{4}$/);
/** Whole numbers of 64 bits come as BigInt. */
const count = z.coerce.number().int().nonnegative();
const chance = z.number().min(0).max(100);

const surveySchema = z.object({
  survey_date: publishedDate,
  published_date: publishedDate,
  meeting: meetingKey,
  meeting_date: publishedDate.nullable(),
  median: z.number().finite(),
  minimum: z.number().finite(),
  maximum: z.number().finite(),
});
export type SurveyRow = Forecast & { surveyDay: string; publishedDay: string };

function parseSurvey(rows: Record<string, unknown>[]): SurveyRow[] {
  return rows
    .map((row) => surveySchema.parse(row))
    .map((row) => ({
      surveyDay: row.survey_date,
      publishedDay: row.published_date,
      meeting: row.meeting,
      date: row.meeting_date,
      median: row.median,
      lowest: row.minimum,
      highest: row.maximum,
    }));
}

const outlookSchema = z.object({
  trade_date: publishedDate,
  meeting: meetingKey,
  meeting_date: publishedDate.nullable(),
  di_rate: computedRate,
  // The reasons are words of the page, which has a sentence for a code it does not know. A new one must not take the table down.
  di_missing: z.string().nullable(),
  largest_fit_error: z.number().finite().nullable(),
  // The sum of one side may pass 100, because the prices are kept as published.
  cut: z.number().nonnegative().nullable(),
  keep: z.number().nonnegative().nullable(),
  hike: z.number().nonnegative().nullable(),
  total: z.number().nonnegative().nullable(),
  contracts_traded: count,
  chance_missing: z.string().nullable(),
});
export type OutlookRow = MeetingOutlook & { day: string; largestFitError: number | null };

function parseOutlooks(rows: Record<string, unknown>[]): OutlookRow[] {
  return rows
    .map((row) => outlookSchema.parse(row))
    .map((row) => ({
      day: row.trade_date,
      meeting: row.meeting,
      date: row.meeting_date,
      di: row.di_rate,
      diMissing: row.di_missing,
      largestFitError: row.largest_fit_error,
      cut: row.cut,
      keep: row.keep,
      hike: row.hike,
      total: row.total,
      contracts: row.contracts_traded,
      chanceMissing: row.chance_missing,
    }));
}

const priceSchema = z.object({ trade_date: publishedDate, meeting: meetingKey, change: z.number().int(), price: chance });

function parsePrices(rows: Record<string, unknown>[]): OptionPrice[] {
  return rows.map((row) => priceSchema.parse(row)).map(({ meeting, change, price }) => ({ meeting, change, price }));
}

const eveSchema = z.object({ meeting: meetingKey, trade_date: publishedDate.nullable(), chance: chance.nullable(), chance_missing: z.string().nullable() });
/** The chance that the options gave to a decision on the last trade date before it. */
export type EveChance = { meeting: string; chance: number | null; chanceMissing: string | null };

function parseEves(rows: Record<string, unknown>[]): EveChance[] {
  return rows.map((row) => eveSchema.parse(row)).map((row) => ({ meeting: row.meeting, chance: row.chance, chanceMissing: row.chance_missing }));
}

/** What is computed from B3's prices is only for the screen, so it is read in no other shape than the slices released for that. */
const B3_PRICES = "b3_deriv_quotes";
const SELIC_SERIES = ["selic_meta", "over"];
const SURVEY_SERIES = "focus_selic_por_reuniao";

export const SURVEY_TABLE: PublishedTable<SurveyRow> = {
  isPublished: (mart) => isOpenMart(mart, "mart_copom_survey", [SURVEY_SERIES]),
  columns: Object.keys(surveySchema.shape),
  parse: parseSurvey,
};
export const OUTLOOK_TABLE: PublishedTable<OutlookRow> = {
  isPublished: (mart) => isSiteSlice(mart, "mart_copom_meeting_daily", B3_PRICES, ...SELIC_SERIES),
  columns: Object.keys(outlookSchema.shape),
  parse: parseOutlooks,
};
export const OPTION_PRICE_TABLE: PublishedTable<OptionPrice> = {
  isPublished: (mart) => isSiteSlice(mart, "mart_copom_option_prices", B3_PRICES),
  columns: Object.keys(priceSchema.shape),
  parse: parsePrices,
};
export const EVE_TABLE: PublishedTable<EveChance> = {
  isPublished: (mart) => isSiteSlice(mart, "mart_copom_decision_eve", B3_PRICES, ...SELIC_SERIES, SURVEY_SERIES),
  columns: Object.keys(eveSchema.shape),
  parse: parseEves,
};
