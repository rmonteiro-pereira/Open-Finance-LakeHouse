export const THEME_STORAGE_KEY = "cruzeiro-theme";

/** Runs before the first paint (see the layout) so a saved choice never flashes the wrong theme. */
export const APPLY_SAVED_THEME_SCRIPT = `try{var t=localStorage.getItem("${THEME_STORAGE_KEY}");if(t==="light"||t==="dark")document.documentElement.dataset.theme=t}catch(e){}`;

/** Runs as the shell arrives, before it is painted. The server draws the shell light, and without this a dark theme would show light until hydration. */
export const APPLY_SHELL_THEME_SCRIPT = `try{var c=document.documentElement.dataset.theme;var d=c?c==="dark":matchMedia("(prefers-color-scheme: dark)").matches;document.currentScript.parentElement.dataset.t=d?"dark":"light"}catch(e){}`;
