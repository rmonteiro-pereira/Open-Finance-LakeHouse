"use client";

import { Dialog } from "@base-ui/react/dialog";
import { Select } from "@base-ui/react/select";
import { Tabs } from "@base-ui/react/tabs";
import { createContext, useContext, useId, useRef, useState, type ReactNode } from "react";

/** Portal target preserves the shell theme and typography. */
export const OverlayHost = createContext<HTMLElement | null>(null);

/** Coordinate filters so a new list dismisses the previous one. */
export const OpenChoice = createContext<{ identity: string | null; change: (identity: string | null) => void }>({ identity: null, change: () => {} });

/** One-value filter with shared open state and keyboard navigation. */
export function Choice({
  label,
  value,
  options,
  onChange,
  triggerText,
}: {
  label: string;
  value: string;
  options: [string, string][];
  onChange: (value: string) => void;
  /** Shows only this text on the trigger instead of the label followed by the current option. */
  triggerText?: string;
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
    <Select.Root open={open.identity === identity} onOpenChange={changeOpen} value={value} onValueChange={(next) => onChange(String(next ?? ""))} modal={false}>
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

/** Shared modal, search, and mobile drawer surface with focus return and dismissal. */
export function Surface({
  title,
  trigger,
  children,
  kind = "dialog",
  navigationTrigger = false,
  active = false,
}: {
  title: string;
  trigger: ReactNode;
  children: ReactNode;
  kind?: "dialog" | "drawer";
  navigationTrigger?: boolean;
  active?: boolean;
}) {
  const host = useContext(OverlayHost);
  const [open, setOpen] = useState(false);
  function followLink(event: React.MouseEvent) {
    if ((event.target as Element).closest("a[href]")) setOpen(false);
  }
  return (
    <Dialog.Root open={open} onOpenChange={setOpen}>
      <Dialog.Trigger data-on={active ? "" : undefined} className={navigationTrigger ? undefined : "btn"} nativeButton={!navigationTrigger} render={navigationTrigger ? <a /> : undefined}>
        {trigger}
      </Dialog.Trigger>
      <Dialog.Portal container={host ?? undefined}>
        <Dialog.Backdrop className="backdrop" />
        <Dialog.Popup className={`modal ${kind}`} onClickCapture={followLink}>
          <div className="drawer-head">
            <Dialog.Title>{title}</Dialog.Title>
            <Dialog.Close className="icon-button" aria-label="Fechar">
              ×
            </Dialog.Close>
          </div>
          {children}
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}

/** Accessible tabs keep selection synchronized with a shareable URL. */
export function TabNavigation({ value, options, onChange }: { value: string; options: [string, string][]; onChange: (value: string) => void }) {
  return (
    <Tabs.Root value={value} onValueChange={(next) => onChange(String(next))} render={<Tabs.List className="tabs" aria-label="Seções da série" />}>
      {options.map(([key, label]) => (
        <Tabs.Tab key={key} value={key} nativeButton={false} render={<span data-tab={label} data-on={value === key ? "" : undefined} />}>
          {label}
        </Tabs.Tab>
      ))}
    </Tabs.Root>
  );
}
