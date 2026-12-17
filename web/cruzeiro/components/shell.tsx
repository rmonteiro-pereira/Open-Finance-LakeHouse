"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState, type ReactNode } from "react";
import { Search } from "./global-search";
import { ThemeToggle } from "../app/theme-toggle";
import { Icon, Mark } from "./icons";
import { isAdmin } from "../domain/admin";
import { OpenChoice, OverlayHost, Surface } from "./primitives";
import { useSession, useSignedInHint } from "./use-session";

const adminEntry = ["menu", "Administração", "/app/admin/pedidos"];

const navigation = [
  ["home", "Início", "/"],
  ["panel", "Painel", "/painel"],
  ["list", "Séries", "/series"],
  ["stocks", "Ações", "/acoes"],
  ["compare", "Comparar", "/comparar"],
  ["plug", "Conectar", "/conectar"],
  ["person", "Entrar", "/app/acesso"],
];

/** Searchable public catalog identity, without observation data. */
export type SearchItem = { key: string; label: string; code: string; sourceLabel: string; href?: string };

/** Responsive rail, top bar, global search and mobile navigation. */
export function Shell({ children, items = [], latest }: { children: ReactNode; items?: SearchItem[]; latest?: string }) {
  const pathname = usePathname();
  // The shell asks for the session inside the account area and, elsewhere, only in a browser that had a signed-in person, so visitors make no account request.
  const signedInBefore = useSignedInHint();
  const { session } = useSession(pathname.startsWith("/app/") || signedInBefore);
  const links = session?.kind === "person" && isAdmin(session.person) ? [...navigation, adminEntry] : navigation;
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
    if (href === "/app/acesso") return pathname.startsWith("/app/") && !pathname.startsWith("/app/admin");
    if (href === adminEntry[2]) return pathname.startsWith("/app/admin");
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
        active={current("/conectar") || pathname.startsWith("/app/")}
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
                <Link href="/app/acesso" className="plain" data-action="gate">
                  Baixar os dados
                </Link>
                <ThemeToggle />
              </div>
            </header>
            <main className="content" id="conteudo">
              {children}
            </main>
            <footer className="site-footer">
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
