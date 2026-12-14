"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useRef, useState, type ReactNode } from "react";
import { ThemeToggle } from "../app/theme-toggle";
import { Icon, Mark } from "./icons";
import { OverlayHost, Surface } from "./primitives";

const navigation = [
  ["home", "Início", "/"],
  ["panel", "Painel", "/painel"],
  ["list", "Séries", "/series"],
  ["compare", "Comparar", "/comparar"],
  ["plug", "Conectar", "/conectar"],
  ["person", "Entrar", "/app/acesso"],
];

/** Searchable public catalog identity, without observation data. */
export type SearchItem = { key: string; label: string; code: string; sourceLabel: string };

function Search({ items }: { items: SearchItem[] }) {
  const [query, setQuery] = useState("");
  const host = useRef<HTMLLabelElement>(null);
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (event.key === "/" && !(event.target instanceof HTMLInputElement) && !(event.target instanceof HTMLTextAreaElement)) {
        event.preventDefault();
        host.current?.querySelector("input")?.focus();
      }
    }
    document.addEventListener("keydown", shortcut);
    return () => document.removeEventListener("keydown", shortcut);
  }, []);
  const found = items.filter((item) => [item.label, item.code, item.sourceLabel, item.key].join(" ").toLocaleLowerCase("pt-BR").includes(query.toLocaleLowerCase("pt-BR")));
  return (
    <>
      <label className="search" ref={host}>
        <input aria-label="Buscar série, fonte ou código" placeholder="Buscar série, fonte ou código" data-search="global" value={query} onChange={(event) => setQuery(event.target.value)} />
        <kbd>/</kbd>
      </label>
      {query && (
        <div id="search-results" className="card">
          {found.map((item) => (
            <Link className="btn" key={item.key} href={`/series/${item.key}`}>
              {item.label} · {item.code}
            </Link>
          ))}
        </div>
      )}
    </>
  );
}

/** Responsive rail, top bar, global search and mobile navigation. */
export function Shell({ children, items = [], latest }: { children: ReactNode; items?: SearchItem[]; latest?: string }) {
  const pathname = usePathname();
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
    return href === "/" ? pathname === "/" : pathname.startsWith(href);
  }
  const mobileNavigation = (
    <nav className="tabbar" aria-label="Navegação principal">
      {navigation.slice(0, 4).map(([image, name, target]) => (
        <Link key={target} href={target} data-on={current(target) ? "" : undefined}>
          <Icon name={image} />
          {name}
        </Link>
      ))}
      <Surface
        navigationTrigger
        active={current("/conectar") || current("/app/acesso")}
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
          {navigation.map(([, label, href]) => (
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
      <div className={`ofl ${phone ? "phone" : "desk"}`} data-t={theme} data-look="v5">
        {!phone && (
          <aside className="rail">
            <Link href="/" aria-label="Cruzeiro, início">
              <Mark />
            </Link>
            {navigation.map(([image, name, target]) => (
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
          {phone && mobileNavigation}
        </div>
        <div ref={setOverlayHost} />
      </div>
    </OverlayHost.Provider>
  );
}
