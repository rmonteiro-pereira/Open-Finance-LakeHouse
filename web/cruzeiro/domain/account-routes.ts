import type { Person } from "./account";

/** Every address of the account area in one place, so a route changes once. */
export const APP_PATH_PREFIX = "/app/";

export const ACCESS_PATH = "/app/acesso";
export const REQUEST_PATH = "/app/acesso/pedido";
export const INVITE_PATH = "/app/acesso/convite";
export const ACCOUNT_PATH = "/app/conta";
export const DELETE_ACCOUNT_PATH = "/app/conta/excluir";
export const KEYS_PATH = "/app/chaves";
export const NEW_KEY_PATH = "/app/chaves/nova";
export const SERIES_PATH = "/app/minhas-series";
export const COMPARISONS_PATH = "/app/minhas-comparacoes";

export const ADMIN_AREA_PATH = "/app/admin";
export const ADMIN_REQUESTS_PATH = "/app/admin/pedidos";
export const ADMIN_INVITES_PATH = "/app/admin/convites";
export const ADMIN_NEW_INVITE_PATH = "/app/admin/convites/novo";
export const PEOPLE_PATH = "/app/admin/pessoas";
export const ADMIN_KEYS_PATH = "/app/admin/chaves";
/** The entry of the administration area. */
export const ADMIN_PATH = ADMIN_REQUESTS_PATH;

/** The address of one tab of the administration area. */
export function adminTabPath(tab: string): string {
  return `${ADMIN_AREA_PATH}/${tab}`;
}

/** A step of the member's own key: renew or cancel. */
export function keyStepPath(keyId: string, step: "renovar" | "cancelar"): string {
  return `${KEYS_PATH}/${encodeURIComponent(keyId)}/${step}`;
}

/** The decision page of a pending access request. */
export function requestDecisionPath(requestId: string, decision: "aprovar" | "recusar"): string {
  return `${ADMIN_REQUESTS_PATH}/${encodeURIComponent(requestId)}/${decision}`;
}

export function revokeInvitePath(inviteId: string): string {
  return `${ADMIN_INVITES_PATH}/${encodeURIComponent(inviteId)}/revogar`;
}

/** The base of the pages that change one person. */
export function personPath(userId: string): string {
  return `${PEOPLE_PATH}/${encodeURIComponent(userId)}`;
}

/** The base of the pages that change one key as an administrator. */
export function adminKeyPath(keyId: string): string {
  return `${ADMIN_KEYS_PATH}/${encodeURIComponent(keyId)}`;
}

/** Who may open the administration screens: an owner whose account is active. */
export function isAdmin(person: Person): boolean {
  return person.role === "owner" && person.status === "active";
}
