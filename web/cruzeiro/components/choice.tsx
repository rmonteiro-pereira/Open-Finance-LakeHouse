"use client";

import { Select } from "@base-ui/react/select";
import { useContext, useId, useRef, useState } from "react";
import { OpenChoice, OverlayHost } from "./primitives";

/** One-value filter with shared open state and keyboard navigation. */
export function Choice({
  label,
  value,
  options,
  onChange,
  triggerText,
  disabled = false,
}: {
  label: string;
  value: string;
  options: [string, string][];
  onChange: (value: string) => void;
  /** Shows only this text on the trigger instead of the label followed by the current option. */
  triggerText?: string;
  disabled?: boolean;
}) {
  const host = useContext(OverlayHost);
  const open = useContext(OpenChoice);
  // Labels can repeat across responsive copies; only the activated instance owns the portal.
  const identity = useId();
  const trigger = useRef<HTMLButtonElement>(null);
  const [canOpenBelow, setCanOpenBelow] = useState(true);
  function changeOpen(next: boolean) {
    const bottom = trigger.current?.getBoundingClientRect().bottom ?? 0;
    // Leave room for readable options when the trigger is near the viewport edge.
    if (next && window.innerHeight - bottom < 336) trigger.current?.scrollIntoView({ block: "center" });
    if (next) setCanOpenBelow(window.innerHeight - (trigger.current?.getBoundingClientRect().bottom ?? 0) >= 160);
    if (next || open.identity === identity) open.change(next ? identity : null);
  }
  const current = options.find(([key]) => key === value)?.[1] ?? "Todas";
  return (
    <Select.Root disabled={disabled} open={open.identity === identity} onOpenChange={changeOpen} value={value} onValueChange={(next) => onChange(String(next ?? ""))} modal={false}>
      <Select.Trigger ref={trigger} className="select" data-filter={label} aria-label={triggerText ? `${label}: ${triggerText}` : undefined}>
        <span className="select-text">
          {triggerText ?? (
            <>
              {label} <small>{current}</small>
            </>
          )}
        </span>
        <Select.Icon className="select-arrow">
          <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true">
            <path d="M2.5 4.5 6 8l3.5-3.5" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </Select.Icon>
      </Select.Trigger>
      <Select.Portal container={host ?? undefined}>
        <Select.Positioner
          className="choice-position"
          sideOffset={4}
          align="start"
          collisionPadding={16}
          alignItemWithTrigger={false}
          collisionAvoidance={{ side: canOpenBelow ? "none" : "flip", align: "shift" }}
        >
          <Select.Popup className="choice-list">
            {options.map(([key, text]) => (
              <Select.Item className="choice" data-choice={label} data-value={key} value={key} key={key}>
                <Select.ItemText>{text}</Select.ItemText>
              </Select.Item>
            ))}
          </Select.Popup>
        </Select.Positioner>
      </Select.Portal>
    </Select.Root>
  );
}
