import assert from "node:assert/strict";
import { status } from "../../server/snapshot";

const forecast = { redistribution: "open", frequency: "weekly", last_date: "2026-12-09", freshness_limit_days: 10 };
const paused = { ...forecast, expected_back_by: "2027-01-20" };

// This series is late from the 11th day, so only the pause explains these two dates.
assert.equal(status(paused, "2027-01-05T09:00:00+00:00"), "fresh");
assert.equal(status(paused, "2027-01-20T23:00:00+00:00"), "fresh");
assert.equal(status(paused, "2027-01-21T09:00:00+00:00"), "late");

assert.equal(status(forecast, "2026-12-19T23:00:00+00:00"), "fresh");
assert.equal(status(forecast, "2026-12-20T00:00:00+00:00"), "late");
assert.equal(status({ ...forecast, freshness_limit_days: null }, "2027-01-05T09:00:00+00:00"), "fresh");
assert.equal(status({ ...forecast, expected_back_by: null }, "2027-01-05T09:00:00+00:00"), "late");
assert.equal(status({ ...paused, redistribution: "derived" }, "2027-01-05T09:00:00+00:00"), "listed only");
