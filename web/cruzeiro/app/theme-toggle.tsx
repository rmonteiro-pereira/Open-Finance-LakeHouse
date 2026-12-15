"use client";

import { useSyncExternalStore } from "react";
import { Icon } from "../components/icons";
import { THEME_STORAGE_KEY } from "./theme-script";

function currentTheme(): "light" | "dark" {
  const chosen = document.documentElement.dataset.theme;
  if (chosen === "light" || chosen === "dark") return chosen;
  return window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

function flipTheme() {
  const next = currentTheme() === "dark" ? "light" : "dark";
  document.documentElement.dataset.theme = next;
  try {
    localStorage.setItem(THEME_STORAGE_KEY, next);
  } catch {
    // Storage can be blocked; the theme still changes for this visit.
  }
}

function subscribe(onChange: () => void) {
  const observer = new MutationObserver(onChange);
  observer.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
  return () => observer.disconnect();
}

/** Toggle the saved light or dark theme. */
export function ThemeToggle() {
  const theme = useSyncExternalStore(subscribe, currentTheme, () => "light");
  return (
    <button type="button" className="theme" data-action="theme" aria-label={`Mudar para ${theme === "light" ? "escuro" : "claro"}`} onClick={flipTheme}>
      <Icon name={theme === "light" ? "moon" : "sun"} />
    </button>
  );
}
