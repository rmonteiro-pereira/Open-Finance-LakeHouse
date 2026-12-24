import { Fragment, type ComponentType, type ReactNode } from "react";

const DATE = String.raw`\d{2}\/\d{2}\/(?:\d{4}|\d{2})`;
const WHOLE_WORDS = new RegExp(String.raw`(pontos?-base[.,;:]?|${DATE})`);
const CURVE_WHOLE_WORDS = new RegExp(`(pontos?-base|${DATE})`);

/** Writes one text of a page: the loaded page with `RateText` or `CurveText`, and the loading one as a bar. */
export type TextWriter = ComponentType<{ children: string }>;

/** This letter is about as wide as a digit in Manrope, so a text without its digits keeps its line breaks. */
export function withoutDigits(text: string): string {
  return text.replace(/\d/g, "a");
}

/** Splitting by a group leaves the matched words at the odd positions. */
function withWholeWords(content: ReactNode, words: RegExp, hidesDigits = false): ReactNode {
  if (typeof content !== "string") return content;
  return content.split(words).map((piece, index) => {
    const isWhole = index % 2 === 1;
    const part = hidesDigits ? withoutDigits(piece) : piece;
    return isWhole ? (
      <span className="atomic" key={index}>
        {part}
      </span>
    ) : (
      <Fragment key={index}>{part}</Fragment>
    );
  });
}

/**
 * Text of a rate page in which a date or "pontos-base", with the punctuation after it, never splits across two lines.
 * Give it a sentence as one string: a browser places the letters of each piece of text separately, so more pieces move the words.
 * Content that is not text passes unchanged, and so does all of it with `wordsMayBreak`, for a state whose approved screen keeps nothing whole.
 * `hidesDigits` is for a page that is still loading.
 */
export function RateText({ children, wordsMayBreak = false, hidesDigits }: { children: ReactNode; wordsMayBreak?: boolean; hidesDigits?: boolean }) {
  return wordsMayBreak ? children : withWholeWords(children, WHOLE_WORDS, hidesDigits);
}

/** The same for the curve page, whose approved line breaks leave the punctuation outside the words kept whole. */
export function CurveText({ children, hidesDigits }: { children: ReactNode; hidesDigits?: boolean }) {
  return withWholeWords(children, CURVE_WHOLE_WORDS, hidesDigits);
}
