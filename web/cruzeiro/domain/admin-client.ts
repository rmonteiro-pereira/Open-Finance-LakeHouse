import { z } from "zod";
import { readList, readPage, submit, submitForAnswer, type AccountFetch, type Answer, type ListRead, type Outcome, type PageRead } from "./account-client";
import {
  adminUserSchema,
  auditEventSchema,
  heldKeySchema,
  inviteSchema,
  issuedInviteSchema,
  pendingRequestSchema,
  type AdminUser,
  type AuditEvent,
  type HeldKey,
  type Invite,
  type IssuedInvite,
  type KeyLimits,
  type PendingRequest,
} from "./admin";

const adminTexts = {
  not_admitted: "Só titulares com acesso ativo usam a administração.",
  owner_required: "Só titulares com acesso ativo usam a administração.",
  not_found: "Este item não está mais disponível. Ele pode ter sido decidido, cancelado ou vencido por outra pessoa.",
  conflict: "Esta ação já foi feita ou não é mais possível. Volte à lista para ver a situação atual.",
  last_owner: "Esta é a última pessoa com papel de Titular. Defina outra pessoa como Titular antes de alterar este papel ou suspender a conta.",
  invalid_request: "Os dados enviados não foram aceitos. Revise e tente de novo.",
};

export function listPendingRequests(fetcher: AccountFetch): Promise<ListRead<PendingRequest>> {
  return readList(fetcher, "/admin/access-requests", pendingRequestSchema, adminTexts);
}

/** Approve a pending request. The API admits the person as a Member; no role is sent. */
export function approveRequest(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/admin/access-requests/${encodeURIComponent(id)}/approve`, "POST", {}, adminTexts);
}

export function refuseRequest(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/admin/access-requests/${encodeURIComponent(id)}/refuse`, "POST", {}, adminTexts);
}

export function listAdminUsers(fetcher: AccountFetch): Promise<ListRead<AdminUser>> {
  return readList(fetcher, "/admin/users", adminUserSchema, adminTexts);
}

/** Change a person's role and status together, as the API requires both. */
export function changeUser(fetcher: AccountFetch, id: string, change: Pick<AdminUser, "role" | "status">): Promise<Answer<AdminUser>> {
  return submitForAnswer(fetcher, `/admin/users/${encodeURIComponent(id)}`, "PATCH", change, adminUserSchema, adminTexts);
}

export function listInvites(fetcher: AccountFetch): Promise<ListRead<Invite>> {
  return readList(fetcher, "/admin/invites", inviteSchema, adminTexts);
}

/** Create an invitation, optionally bound to an e-mail. The answer carries the only copy of the secret. */
export function createInvite(fetcher: AccountFetch, email: string): Promise<Answer<IssuedInvite>> {
  const trimmed = email.trim();
  const body = trimmed ? { email: trimmed } : {};
  return submitForAnswer(fetcher, "/admin/invites", "POST", body, issuedInviteSchema, adminTexts);
}

export function revokeInvite(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/admin/invites/${encodeURIComponent(id)}`, "DELETE", undefined, adminTexts);
}

export function listAllKeys(fetcher: AccountFetch): Promise<ListRead<HeldKey>> {
  return readList(fetcher, "/admin/keys", heldKeySchema, adminTexts);
}

export function changeKeyLimits(fetcher: AccountFetch, id: string, limits: KeyLimits): Promise<Answer<unknown>> {
  return submitForAnswer(fetcher, `/admin/keys/${encodeURIComponent(id)}`, "PATCH", limits, z.unknown(), adminTexts);
}

export function cancelAnyKey(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/admin/keys/${encodeURIComponent(id)}`, "DELETE", undefined, adminTexts);
}

/** One page of the history, newest first. */
export function readAuditPage(fetcher: AccountFetch, limit: number, cursor: string | null): Promise<PageRead<AuditEvent>> {
  return readPage(fetcher, "/admin/audit", auditEventSchema, limit, cursor);
}
