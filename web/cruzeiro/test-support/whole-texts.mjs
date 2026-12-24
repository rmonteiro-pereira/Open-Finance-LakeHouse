// How the texts of the three rate pages are cut into pieces, which decides where the letters stand and where the lines break.
import { expect } from "bun:test";
import { renderToString } from "react-dom/server";

/** React writes this between two pieces of text that stand side by side. */
const SEAM = "<!-- -->";
/** The approved page writes this note as a piece of its own. */
const SEPARATE_NOTES = / · sem dado(?=<)/;
const DATE = String.raw`\d{2}\/\d{2}\/(?:\d{4}|\d{2})`;
const WHOLE_WORDS = { withPunctuation: String.raw`pontos?-base[.,;:]?|${DATE}`, alone: `pontos?-base|${DATE}`, none: null };

/** Pictures, lists of options and the grey bars of a loading page have no words to keep whole. */
const UNREAD_PARTS = [/<(svg|select)\b.*?<\/\1>/gs, /<button[^>]* aria-haspopup="listbox".*?<\/button>/gs, /<span class="loading-bar"[^>]*>(?:[^<]|<span class="atomic">[^<]*<\/span>)*<\/span>/g];
const readTexts = (html) => UNREAD_PARTS.reduce((rest, part) => rest.replace(part, ""), html);

/**
 * The page as HTML, once its texts are known to be whole: no sentence comes in several pieces, and the dates and "pontos-base" do not break.
 * `wholeWords` says what the approved page keeps together: the words with their punctuation, the words alone, or nothing.
 */
export function htmlWithWholeTexts(page, wholeWords) {
  const html = renderToString(page);
  const texts = readTexts(html);
  const seams = [...texts.matchAll(new RegExp(`[^>]*${SEAM}[^<]*<`, "g"))].map(([seam]) => seam).filter((seam) => !SEPARATE_NOTES.test(seam));
  expect(seams).toEqual([]);
  const words = WHOLE_WORDS[wholeWords];
  const together = [...texts.matchAll(/<span class="atomic">([^<]*)<\/span>/g)].map(([, text]) => text);
  if (words === null) {
    expect(together).toEqual([]);
  } else {
    expect(together.filter((text) => !new RegExp(`^(?:${words})$`).test(text))).toEqual([]);
    const loose = texts.replace(/<span class="atomic">[^<]*<\/span>/g, "").matchAll(new RegExp(`>[^<]*(?:${words})[^<]*<`, "g"));
    expect([...loose].map(([text]) => text)).toEqual([]);
  }
  return html.replaceAll(SEAM, "");
}
