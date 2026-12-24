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

/** For each digit from 0 to 9, the letter nearest to its width in Manrope. They are for a box as wide as its text, and for a text whose line breaks hang on a pixel or less. */
const LETTERS_AS_WIDE = "BtEcoeSFeS";

export function withLettersAsWide(text: string): string {
  return text.replace(/\d/g, (digit) => LETTERS_AS_WIDE[Number(digit)]);
}

/** How a loading page writes its digits: as one letter of about their width, or each as the letter nearest to it. */
type HiddenDigits = boolean | "eachWidth";
const DIGIT_WRITERS = { usual: withoutDigits, eachWidth: withLettersAsWide };

/** Splitting by a group leaves the matched words at the odd positions. */
function withWholeWords(content: ReactNode, words: RegExp, hidesDigits: HiddenDigits = false): ReactNode {
  if (typeof content !== "string") return content;
  const writeDigits = DIGIT_WRITERS[hidesDigits === "eachWidth" ? "eachWidth" : "usual"];
  return content.split(words).map((piece, index) => {
    const isWhole = index % 2 === 1;
    const part = hidesDigits ? writeDigits(piece) : piece;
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
export function RateText({ children, wordsMayBreak = false, hidesDigits }: { children: ReactNode; wordsMayBreak?: boolean; hidesDigits?: HiddenDigits }) {
  return wordsMayBreak ? children : withWholeWords(children, WHOLE_WORDS, hidesDigits);
}

/** The same for the curve page, whose approved line breaks leave the punctuation outside the words kept whole. */
export function CurveText({ children, hidesDigits }: { children: ReactNode; hidesDigits?: HiddenDigits }) {
  return withWholeWords(children, CURVE_WHOLE_WORDS, hidesDigits);
}
