import { Fragment } from "react";
import { CodeTokens } from "./code-tokens";

/** Keep the approved address token boundaries while using the configured site. */
export function ConnectionAddress({ origin, suffix }: { origin: string; suffix: string }) {
  if (!origin) return <code className="api-address">endereço ainda não configurado</code>;
  const address = new URL(origin);
  const parts = suffix.split("/");
  return (
    <code className="api-address">
      <span>{address.protocol}/</span>
      <span>/</span>
      <span>
        <CodeTokens text={`${address.host}/`} />
      </span>
      {parts.map((part, index) => (
        <Fragment key={part}>
          <span>
            {part}
            {index < parts.length - 1 ? "/" : ""}
          </span>
        </Fragment>
      ))}
    </code>
  );
}
