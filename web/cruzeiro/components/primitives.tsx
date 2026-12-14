"use client";

import { Dialog } from "@base-ui/react/dialog";
import { Tabs } from "@base-ui/react/tabs";
import type { ReactNode } from "react";

/** Token-styled select with library keyboard navigation and positioning. */
export function Choice({ label, value, options, onChange }: { label: string; value: string; options: [string, string][]; onChange: (value: string) => void }) {
  function choose(event: React.MouseEvent<HTMLButtonElement>, next: string) {
    event.currentTarget.closest("details")?.removeAttribute("open");
    onChange(next);
  }
  return (
    <details className="select">
      <summary>
        {label} <small>{options.find(([key]) => key === value)?.[1] ?? "Todas"}</small>
      </summary>
      <div className="choices">
        {options.map(([key, text]) => (
          <button className="plain" data-choice={label} data-value={key} key={key} onClick={(event) => choose(event, key)}>
            {text}
          </button>
        ))}
      </div>
    </details>
  );
}

/** Shared modal, search, and mobile drawer surface with focus return and dismissal. */
export function Surface({
  title,
  trigger,
  children,
  kind = "dialog",
  navigationTrigger = false,
}: {
  title: string;
  trigger: ReactNode;
  children: ReactNode;
  kind?: "dialog" | "drawer";
  navigationTrigger?: boolean;
}) {
  return (
    <Dialog.Root>
      <Dialog.Trigger className={navigationTrigger ? undefined : "btn"} nativeButton={!navigationTrigger} render={navigationTrigger ? <a /> : undefined}>
        {trigger}
      </Dialog.Trigger>
      <Dialog.Portal>
        <Dialog.Backdrop className="backdrop" />
        <Dialog.Popup className={`modal ${kind}`}>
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
