import type { Session } from "./account-client";
import { isAdmin } from "./admin";

export type ShellLink = readonly [icon: string, label: string, href: string];

export const ACCESS_PATH = "/app/acesso";
export const ACCOUNT_PATH = "/app/conta";
export const ADMIN_PATH = "/app/admin/pedidos";

const publicLinks: ShellLink[] = [
  ["home", "Início", "/"],
  ["panel", "Painel", "/painel"],
  ["list", "Séries", "/series"],
  ["stocks", "Ações", "/acoes"],
  ["compare", "Comparar", "/comparar"],
  ["plug", "Conectar", "/conectar"],
];

/** The navigation entries: a visitor sees "Entrar", a signed-in person sees "Conta", and owners also see "Administração". */
export function shellLinks(session: Session | null): ShellLink[] {
  if (session?.kind !== "person") return [...publicLinks, ["person", "Entrar", ACCESS_PATH]];
  const links: ShellLink[] = [...publicLinks, ["person", "Conta", ACCOUNT_PATH]];
  if (isAdmin(session.person)) links.push(["menu", "Administração", ADMIN_PATH]);
  return links;
}
