import { Fragment, type ReactNode } from "react";

const UNBREAKABLE_WORDS = /(pontos?-base[.,;:]?|\d{2}\/\d{2}\/(?:\d{4}|\d{2}))/;

/** Text of a rate page in which a date or "pontos-base", with the punctuation after it, never splits across two lines. Content that is not text passes unchanged. */
export function RateText({ children }: { children: ReactNode }) {
  if (typeof children !== "string") return children;
  return children.split(UNBREAKABLE_WORDS).map((part, index) => {
    // Splitting by a group leaves the matched words at the odd positions.
    const isUnbreakable = index % 2 === 1;
    return isUnbreakable ? (
      <span className="atomic" key={index}>
        {part}
      </span>
    ) : (
      <Fragment key={index}>{part}</Fragment>
    );
  });
}
