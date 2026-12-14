"use client";

import { useState } from "react";

/** Copy the visible example without exposing credentials. */
export function CopyButton({ target, label }: { target: string; label: string }) {
  const [status, setStatus] = useState("");
  async function copy() {
    try {
      await navigator.clipboard.writeText(document.getElementById(target)?.textContent ?? "");
      setStatus("Copiado");
    } catch {
      setStatus("Selecione e copie o texto acima.");
    }
  }
  return (
    <>
      <button className="btn" onClick={copy}>
        {label}
      </button>
      {status && <span role="status">{status}</span>}
    </>
  );
}
