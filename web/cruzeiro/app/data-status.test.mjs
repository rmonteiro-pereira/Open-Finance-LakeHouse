import { expect, test } from "bun:test";
import { describeDataStatus } from "./data-status";

const now = new Date("2026-12-02T12:00:00Z");

test("a snapshot from the last two days reads as updated, with its date", () => {
  expect(describeDataStatus("2026-12-01T03:00:00Z", now)).toEqual({ kind: "updated", sentence: "Dados atualizados em 1 de dezembro de 2026" });
  expect(describeDataStatus("2026-11-30T12:00:00Z", now).kind).toBe("updated");
});

test("an older snapshot reads as paused since its date", () => {
  expect(describeDataStatus("2026-11-29T03:00:00Z", now)).toEqual({ kind: "paused", sentence: "Coleta pausada desde 29 de novembro de 2026" });
});

test("a generated_at that is not a usable date is an error, not a sentence", () => {
  for (const unusable of ["ontem", null, undefined, 0, "2026-12-03T12:00:00Z"]) {
    expect(() => describeDataStatus(unusable, now)).toThrow("not a usable date");
  }
  expect(describeDataStatus("2026-12-02T12:20:00Z", now).kind).toBe("updated");
});
