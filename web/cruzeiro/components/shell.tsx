"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState, type ReactNode } from "react";
import { TreasurySource } from "./treasury-source";
import { Search } from "./global-search";
import { ThemeToggle } from "../app/theme-toggle";
import { Icon, Mark } from "./icons";
import { ACCESS_PATH, ACCOUNT_PATH, ADMIN_AREA_PATH, ADMIN_PATH, APP_PATH_PREFIX } from "../domain/account-routes";
import { shellLinks } from "../domain/shell-links";
import { OpenChoice, OverlayHost, Surface } from "./primitives";
import { useSession, useSignedInHint } from "./use-session";

/** Searchable public catalog identity, without observation data. */
export type SearchItem = { key: string; label: string; code: string; sourceLabel: string; href?: string };

/** Responsive rail, top bar, global search and mobile navigation. */
export function Shell({ children, items = [], latest }: { children: ReactNode; items?: SearchItem[]; latest?: string }) {
  const pathname = usePathname();
  // The shell asks for the session inside the account area and, elsewhere, only in a browser that had a signed-in person, so visitors make no account request.
  const signedInBefore = useSignedInHint();
  const { session } = useSession(pathname.startsWith(APP_PATH_PREFIX) || signedInBefore);
  const links = shellLinks(session);
  const [openChoice, setOpenChoice] = useState<string | null>(null);
  const [phone, setPhone] = useState(false);
  const [theme, setTheme] = useState("light");
  const [overlayHost, setOverlayHost] = useState<HTMLElement | null>(null);
  useEffect(() => {
    const viewport = window.matchMedia("(max-width: 900px)");
    function synchronize() {
      setPhone(viewport.matches);
      setTheme(document.documentElement.dataset.theme ?? (window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light"));
    }
    const observer = new MutationObserver(synchronize);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    viewport.addEventListener("change", synchronize);
    synchronize();
    return () => {
      observer.disconnect();
      viewport.removeEventListener("change", synchronize);
    };
  }, []);
  function current(href: string) {
    if (href === ACCESS_PATH || href === ACCOUNT_PATH) return pathname.startsWith(APP_PATH_PREFIX) && !pathname.startsWith(ADMIN_AREA_PATH);
    if (href === ADMIN_PATH) return pathname.startsWith(ADMIN_AREA_PATH);
    return href === "/" ? pathname === "/" : pathname.startsWith(href);
  }
  const mobileNavigation = (
    <nav className="tabbar" aria-label="Navegação principal">
      {links.slice(0, 4).map(([image, name, target]) => (
        <Link key={target} href={target} data-on={current(target) ? "" : undefined}>
          <Icon name={image} />
          {name}
        </Link>
      ))}
      <Surface
        navigationTrigger
        active={current("/conectar") || current("/renda-fixa") || pathname.startsWith(APP_PATH_PREFIX)}
        title="Menu"
        trigger={
          <>
            <Icon name="menu" />
            Menu
          </>
        }
        kind="drawer"
      >
        <nav className="menu-links">
          {links.map(([, label, href]) => (
            <Link key={href} href={href}>
              {label}
            </Link>
          ))}
        </nav>
      </Surface>
    </nav>
  );
  return (
    <OverlayHost.Provider value={overlayHost}>
      <OpenChoice.Provider value={{ label: openChoice, change: setOpenChoice }}>
        <div className={`ofl ${phone ? "phone" : "desk"}`} data-t={theme} data-look="v5">
          {!phone && (
            <aside className="rail">
              <Link href="/" aria-label="Cruzeiro, início">
                <Mark />
              </Link>
              {links.map(([image, name, target]) => (
                <Link key={target} href={target} title={name} aria-label={name} data-on={current(target) ? "" : undefined}>
                  <Icon name={image} />
                  <span className="rail-label">{name}</span>
                </Link>
              ))}
            </aside>
          )}
          <div className="main">
            <header className="topbar">
              {phone && <Mark size={24} />}
              <Link href="/" className="brand">
                <b>Cruzeiro</b>
                <small>open lakehouse financeiro</small>
              </Link>
              <Search items={items} />
              <div className="right">
                {latest && <span>Dados até {latest.replace(/\/(\d{2})(\d{2})$/, "/$2")}</span>}
                <Link href={ACCESS_PATH} className="plain" data-action="gate">
                  Baixar os dados
                </Link>
                <ThemeToggle />
              </div>
            </header>
            <main className="content" id="conteudo">
              {children}
            </main>
            <footer className="site-footer" data-treasury={pathname.startsWith("/renda-fixa") || undefined}>
              {pathname.startsWith("/renda-fixa") && <TreasurySource />}
              <Link href="/creditos">Créditos e licenças</Link>
            </footer>
            {phone && mobileNavigation}
          </div>
          <div className="overlay-host" ref={setOverlayHost} />
        </div>
      </OpenChoice.Provider>
    </OverlayHost.Provider>
  );
}
