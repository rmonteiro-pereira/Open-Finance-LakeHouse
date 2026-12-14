"use client";

import { Dialog } from "@base-ui/react/dialog";
import { Select } from "@base-ui/react/select";
import { Tabs } from "@base-ui/react/tabs";
import { usePathname } from "next/navigation";
import { createContext, useContext, type ReactNode } from "react";

/** Element inside the themed shell that receives lists and dialogs. Outside it they would lose colours and type. */
export const OverlayHost = createContext<HTMLElement | null>(null);

/** One-value filter. The library keeps a single list open and closes it on Esc, on a choice and on a click outside. */
export function Choice({ label, value, options, onChange }: { label: string; value: string; options: [string, string][]; onChange: (value: string) => void }) {
  const host = useContext(OverlayHost);
  const current = options.find(([key]) => key === value)?.[1] ?? "Todas";
  return (
    <Select.Root value={value} onValueChange={(next) => onChange(String(next ?? ""))} modal={false}>
      <Select.Trigger className="select" data-filter={label}>
        <span className="select-text">
          {label} <small>{current}</small>
        </span>
        <Select.Icon className="select-arrow">
          <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true">
            <path d="M2.5 4.5 6 8l3.5-3.5" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </Select.Icon>
      </Select.Trigger>
      <Select.Portal container={host ?? undefined}>
        <Select.Positioner className="choice-position" sideOffset={4} align="start" collisionPadding={16} alignItemWithTrigger={false}>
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
  // A new page gets a new dialog, so following a link in the menu also closes it.
  const pathname = usePathname();
  return (
    <Dialog.Root key={pathname}>
      <Dialog.Trigger data-on={active ? "" : undefined} className={navigationTrigger ? undefined : "btn"} nativeButton={!navigationTrigger} render={navigationTrigger ? <a /> : undefined}>
        {trigger}
      </Dialog.Trigger>
      <Dialog.Portal container={host ?? undefined}>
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
