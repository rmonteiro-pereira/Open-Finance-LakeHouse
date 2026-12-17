import { Fragment } from "react";

/** An e-mail that may only break after "@" or a dot, dash or underscore, as the approved screens do, never in the middle of a word. */
export function EmailText({ address }: { address: string }) {
  const pieces = address.split(/([./_@-])/);
  return (
    <span className="email">
      {pieces.map((piece, index) => (
        <Fragment key={index}>
          {piece}
          {index % 2 === 1 ? <wbr /> : null}
        </Fragment>
      ))}
    </span>
  );
}
