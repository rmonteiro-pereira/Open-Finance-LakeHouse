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

/** For each digit from 0 to 9, the letter nearest to its width in Manrope. */
const LETTERS_AS_WIDE = "BtEcoeSFeS";

function withLettersAsWide(text: string): string {
  return text.replace(/\d/g, (digit) => LETTERS_AS_WIDE[Number(digit)]);
}

/** Tabular digits all have one width. "B" is a little narrower and "R" a little wider, so in turns they keep the width of a number, whatever its digits are. */
const TABULAR_LETTERS = "BR";

function withTabularLetters(text: string): string {
  return text.replace(/\d+/g, (number) => number.replace(/\d/g, (_digit, place: number) => TABULAR_LETTERS[place % 2]));
}

/**
 * The style of the digits of a text in Manrope. The site has tabular ones, which a title, an opening sentence and the list of meetings keep.
 * A rule of the style sheet that sets `font` in one piece brings the proportional ones back, as for small texts, buttons, the names in a table and the list of bonds.
 */
export type DigitStyle = "proportional" | "tabular";
/**
 * How a loading page writes the digits: as one letter of about their width, or as letters as wide as the digits of a style.
 * "ofTrueText" is for a name or a date that is public and right, never for an invented number: the style sheet writes the word itself, so its width is exact.
 */
export type HiddenDigits = true | DigitStyle | "ofTrueText";
const DIGIT_WRITERS: Record<DigitStyle, (text: string) => string> = { proportional: withLettersAsWide, tabular: withTabularLetters };

/** The text of a loading page. A box as wide as its text, and a text whose lines may fill the page to a pixel, need the style of their digits. */
export function withHiddenDigits(text: string, digits: true | DigitStyle): string {
  return digits === true ? withoutDigits(text) : DIGIT_WRITERS[digits](text);
}

/** Each word with a digit is left to the style sheet, which draws it in the bar. It is not text of the page, so nobody reads, copies or hears it. */
function withDrawnWords(text: string): ReactNode {
  return text.split(/(\S*\d\S*)/).map((piece, index) => (index % 2 === 1 ? <span className="drawn-word" data-word={piece} key={index} /> : piece));
}

function hidden(text: string, digits: HiddenDigits): ReactNode {
  return digits === "ofTrueText" ? withDrawnWords(text) : withHiddenDigits(text, digits);
}

/** Splitting by a group leaves the matched words at the odd positions. */
function withWholeWords(content: ReactNode, words: RegExp, hidesDigits?: HiddenDigits): ReactNode {
  if (typeof content !== "string") return content;
  return content.split(words).map((piece, index) => {
    const isWhole = index % 2 === 1;
    const part = hidesDigits ? hidden(piece, hidesDigits) : piece;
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
