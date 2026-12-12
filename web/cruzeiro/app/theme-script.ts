export const THEME_STORAGE_KEY = "cruzeiro-theme";

/** Runs before the first paint (see the layout) so a saved choice never flashes the wrong theme. */
export const APPLY_SAVED_THEME_SCRIPT = `try{var t=localStorage.getItem("${THEME_STORAGE_KEY}");if(t==="light"||t==="dark")document.documentElement.dataset.theme=t}catch(e){}`;
