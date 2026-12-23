/*
 * Made-up rows in the shape that the approved Copom page reads. Only the dates of the meetings are real, because the page knows them.
 * No rate, price or number of contracts comes from B3 or from the Focus survey.
 */
const DATES = ["2025-12-19", "2026-03-17", "2026-03-18", "2026-06-24", "2026-09-21", "2026-11-19", "2026-12-14", "2026-12-21"];
const DAY_WITHOUT_OPTIONS = "2026-06-24";
const DAY_WITHOUT_ESTIMATE = "2026-03-17";
const MEETING_DAYS = [
  ["2025-01-29", "2025-03-19", "2025-05-07", "2025-06-18", "2025-07-30", "2025-09-17", "2025-11-05", "2025-12-10"],
  ["2026-01-28", "2026-03-18", "2026-04-29", "2026-06-17", "2026-08-05", "2026-09-16", "2026-11-04", "2026-12-09"],
  ["2027-01-27", "2027-03-17", "2027-04-28", "2027-06-16", "2027-08-04", "2027-09-22", "2027-10-27", "2027-12-08"],
];
const FIRST_YEAR = 2025;
const LAST_SURVEY_YEAR = 2028;
const MEETINGS_WITH_OPTIONS = 4;
/** The decision of each meeting of the first two years, in basis points. */
const DECISIONS = [25, 0, -25, -50, 0, 25, 0, 0, 0, -25, 0, -50, -25, 0, 25, 0];
const FIRST_TARGET = 7;
const CHANGES = [-75, -50, -25, 0, 25, 50, 100];

function meetingList() {
  const dated = MEETING_DAYS.flatMap((days, year) => days.map((date, index) => ({ key: `R${index + 1}/${FIRST_YEAR + year}`, date })));
  const undated = Array.from({ length: 8 }, (_, index) => ({ key: `R${index + 1}/${LAST_SURVEY_YEAR}`, date: null }));
  return [...dated, ...undated];
}

function decidedRates(meetings) {
  let target = FIRST_TARGET;
  return DECISIONS.map((change, index) => {
    target += change / 100;
    return [meetings[index].date, target, change];
  });
}

function roundedTo(value, step) {
  return Number((Math.round(value / step) * step).toFixed(4));
}

/** The surveys move in steps of an eighth of a point, so some medians fall between two decisions. The last meetings of the first day have none. */
function survey(ahead, selic, place) {
  const shown = place === 0 ? ahead.slice(0, 16) : ahead;
  return Object.fromEntries(
    shown.map(({ key }, index) => {
      const median = roundedTo(selic - index * 0.15 + Math.sin(place + index) / 5, 0.125);
      return [key, { median, low: median - 0.25 * (1 + (index % 4)), high: median + 0.5 + 0.25 * (index % 3), answers: 9 }];
    }),
  );
}

function options(place, index) {
  const prices = {};
  const zeroStrikes = [];
  for (const change of CHANGES) {
    const price = Number(Math.max(0, 61.37 - Math.abs(change - 25 * ((place % 3) - 1)) * (0.9 + index / 10) + place / 7).toFixed(2));
    if (price > 0) prices[change] = price;
    else zeroStrikes.push(String(100000 + change * 10).padStart(6, "0"));
  }
  const sum = (test) =>
    Number(
      Object.entries(prices)
        .reduce((total, [change, price]) => (test(Number(change)) ? total + price : total), 0)
        .toFixed(4),
    );
  return { prices, traded: place % 2 ? 0 : 1234 * (index + 1), zeroStrikes, total: sum(() => true), groups: [sum((change) => change < 0), sum((change) => change === 0), sum((change) => change > 0)] };
}
const NO_OPTIONS = { prices: {}, traded: 0, zeroStrikes: [], total: null, groups: [0, 0, 0] };

function snapshot(date, place, { meetings, events }) {
  const [decidedDate, selic] = events.findLast(([day]) => day < date);
  const dated = meetings.filter((meeting) => meeting.date && meeting.date >= date);
  const hasOptions = date !== DAY_WITHOUT_OPTIONS;
  const hasEstimate = date !== DAY_WITHOUT_ESTIMATE;
  return {
    date,
    surveyDate: date,
    selic,
    decidedDate,
    next: dated[0].key,
    di: hasEstimate ? Object.fromEntries(dated.map(({ key }, index) => [key, Number((selic + 0.0137 * index - Math.cos(place + index) / 9).toFixed(8))])) : {},
    error: hasEstimate ? 0.3 + place / 7 : null,
    options: Object.fromEntries(dated.map(({ key }, index) => [key, hasOptions && index < MEETINGS_WITH_OPTIONS ? options(place, index) : NO_OPTIONS])),
    optionMeetings: dated.slice(0, 3).map(({ key }) => key),
    optionsMissing: !hasOptions,
  };
}

/** The eves name days of the page, one of them with a survey that missed the decision. */
function pastDecisions(events) {
  return events
    .filter(([date]) => date > DATES[0])
    .map(([date, rate, change], index) => {
      const eve = DATES.findLast((day) => day < date);
      return { date, rate, change, surveyDate: eve, survey: index === 2 ? rate - 0.25 : rate, optionDate: eve, option: index === 4 ? null : 50.25 + index };
    });
}

export function madeUpCopom() {
  const meetings = meetingList();
  const events = decidedRates(meetings);
  const snapshots = DATES.map((date, place) => snapshot(date, place, { meetings, events }));
  const surveys = Object.fromEntries(
    DATES.map((date, place) => [
      date,
      survey(
        meetings.filter((meeting) => !meeting.date || meeting.date >= date),
        snapshots[place].selic,
        place,
      ),
    ]),
  );
  return { dates: DATES, snapshots, meetings, surveyDates: DATES, surveys, past: pastDecisions(events), events, spread: 0.1 };
}
