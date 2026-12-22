import { expect, test } from "bun:test";
import { runInNewContext } from "node:vm";
import { APPLY_SHELL_THEME_SCRIPT } from "./theme-script";

function shellTheme({ saved, systemIsDark }) {
  const shell = { dataset: { t: "light" } };
  const document = { documentElement: { dataset: saved ? { theme: saved } : {} }, currentScript: { parentElement: shell } };
  runInNewContext(APPLY_SHELL_THEME_SCRIPT, { document, matchMedia: () => ({ matches: systemIsDark }) });
  return shell.dataset.t;
}

test("the shell opens in the saved theme, or in the system's when nothing is saved", () => {
  expect(shellTheme({ saved: "dark", systemIsDark: false })).toBe("dark");
  expect(shellTheme({ saved: "light", systemIsDark: true })).toBe("light");
  expect(shellTheme({ systemIsDark: true })).toBe("dark");
  expect(shellTheme({ systemIsDark: false })).toBe("light");
});
