// Made-up expectations for the tests of the Copom page. No number comes from B3 or from the Focus survey.

export function forecast(meeting, date, median, { lowest = median - 1, highest = median + 1 } = {}) {
  return { meeting, date, median, lowest, highest };
}

export function outlook(meeting, date, changes = {}) {
  return { meeting, date, di: null, diMissing: null, cut: null, keep: null, hike: null, total: null, contracts: 0, chanceMissing: null, ...changes };
}

/** A meeting with an estimate and with three option prices, which add up to 99. */
export function pricedOutlook(meeting, date, di, changes = {}) {
  return outlook(meeting, date, { di, cut: 20, keep: 70, hike: 9, total: 99, contracts: 12, ...changes });
}

export const UNPUBLISHED = { diMissing: "calendar_not_published", chanceMissing: "calendar_not_published" };

export function copomDay(day, { surveyDay = null, focusUnavailable = false, forecasts = [], outlooks = [], prices = [], largestFitError = 0.5 } = {}) {
  return { day, surveyDay, focusUnavailable, forecasts, outlooks, prices, largestFitError };
}

export function price(meeting, change, value) {
  return { meeting, change, price: value };
}

export function decision(meeting, meetingDate, effectiveDate, target, previous) {
  return { meeting, meeting_date: meetingDate, effective_date: effectiveDate, selic_target: target, previous_target: previous, in_force_since: effectiveDate };
}
