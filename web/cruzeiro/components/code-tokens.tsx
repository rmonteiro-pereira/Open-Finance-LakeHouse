import { Fragment } from "react";

/** Approved break opportunities keep long code tokens readable at phone widths. */
export function CodeTokens({ text }: { text: string }) {
  if (!/[^\s]{24,}/.test(text)) return <>{text}</>;
  return (
    <>
      {text.split(/([./_@-])/).map((piece, index) => (
        <Fragment key={index}>
          {piece}
          {/^[./_@-]$/.test(piece) && <wbr />}
        </Fragment>
      ))}
    </>
  );
}
