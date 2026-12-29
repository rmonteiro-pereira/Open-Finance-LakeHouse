"use client";

import { useSyncExternalStore } from "react";
import { Icon } from "../components/icons";
import { THEME_STORAGE_KEY } from "./theme-script";

type Theme = "light" | "dark";

const SYSTEM_IS_DARK = "(prefers-color-scheme: dark)";

function currentTheme(): Theme {
  const chosen = document.documentElement.dataset.theme;
  if (chosen === "light" || chosen === "dark") return chosen;
  return window.matchMedia(SYSTEM_IS_DARK).matches ? "dark" : "light";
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
  // Without a saved choice, the page follows the system while it is open.
  const system = window.matchMedia(SYSTEM_IS_DARK);
  system.addEventListener("change", onChange);
  return () => {
    observer.disconnect();
    system.removeEventListener("change", onChange);
  };
}

/** The theme on screen. The shell and its button read it from here, so they cannot disagree. */
export function useTheme(): Theme {
  return useSyncExternalStore(subscribe, currentTheme, () => "light");
}

/** Toggle the saved light or dark theme. */
export function ThemeToggle() {
  const theme = useTheme();
  return (
    <button type="button" className="theme" data-action="theme" aria-label={`Mudar para ${theme === "light" ? "escuro" : "claro"}`} onClick={flipTheme}>
      <Icon name={theme === "light" ? "moon" : "sun"} />
    </button>
  );
}
