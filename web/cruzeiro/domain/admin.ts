import { z } from "zod";
import { availabilitySchema, dateText, dateTimeText, roleLabel, roleSchema, type Person } from "./account";
import { keySchema, type ApiKey } from "./keys";

/** A person waiting for an answer, as `GET /account-api/admin/access-requests` lists them. */
export const pendingRequestSchema = z.object({
  id: z.string().min(1),
  user_id: z.string().min(1),
  name: z.string(),
  email: z.string(),
  reason: z.string(),
  created_at: z.string(),
});
export type PendingRequest = z.infer<typeof pendingRequestSchema>;

/** A person as `GET /account-api/admin/users` lists them. */
export const adminUserSchema = z.object({
  id: z.string().min(1),
  name: z.string(),
  email: z.string(),
  role: roleSchema,
  status: z.enum(["pending", "active", "suspended", "refused", "deleted"]),
});
export type AdminUser = z.infer<typeof adminUserSchema>;

/** An invitation as `GET /account-api/admin/invites` lists it. The secret is never part of it. */
export const inviteSchema = z.object({
  id: z.string().min(1),
  email: z.string().nullable(),
  created_by: z.string(),
  created_at: z.string(),
  expires_at: z.string(),
  used_at: z.string().nullable(),
  used_by: z.string().nullable(),
  revoked_at: z.string().nullable(),
});
export type Invite = z.infer<typeof inviteSchema>;

/** A new invitation and its secret, which the API shows once. */
export const issuedInviteSchema = z.object({ invite: inviteSchema, credential: z.string().min(1) });
export type IssuedInvite = z.infer<typeof issuedInviteSchema>;

/** A key with the name and e-mail of its holder, as `GET /account-api/admin/keys` lists it. */
export const heldKeySchema = keySchema.extend({ holder_name: z.string(), holder_email: z.string() });
export type HeldKey = z.infer<typeof heldKeySchema>;

/** What the log says an event changed: ids and role or status names only. A key the API does not know is refused. */
export const auditDetailSchema = z.strictObject({
  applicant_id: z.uuid().optional(),
  role: roleSchema.optional(),
  role_from: roleSchema.optional(),
  role_to: roleSchema.optional(),
  status_from: availabilitySchema.optional(),
  status_to: availabilitySchema.optional(),
});
export type AuditDetail = z.infer<typeof auditDetailSchema>;

/** One recorded action, as `GET /account-api/admin/audit` lists it, newest first. */
export const auditEventSchema = z.object({
  id: z.string().min(1),
  actor_id: z.string().min(1),
  action: z.string(),
  target_id: z.string(),
  request_id: z.string(),
  result: z.enum(["success", "denied", "failure"]),
  occurred_at: z.string(),
  // Only entries written after the account service started recording detail carry it.
  detail: auditDetailSchema.nullable().optional(),
});
export type AuditEvent = z.infer<typeof auditEventSchema>;

/** Who may open the administration screens: an owner whose account is active. */
export function isAdmin(person: Person): boolean {
  return person.role === "owner" && person.status === "active";
}

/** The first name, which is how the approved screens address a person in titles. */
export function firstName(name: string): string {
  return name.trim().split(/\s+/)[0] ?? "";
}

/** The name shown for a person; an erased account has none. */
export function displayName(name: string | undefined): string {
  return name && name.trim().length > 0 ? name : "Pessoa excluída";
}

/** How a person is named inside a sentence: the first name, or "Pessoa excluída" in full for an erased account. */
export function sentenceName(name: string | undefined): string {
  return name && name.trim().length > 0 ? firstName(name) : "Pessoa excluída";
}

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

/** "há 2 dias", "há 3 horas" or "há pouco", counted from `now`. */
export function ageText(iso: string, now: Date): string {
  const elapsed = now.getTime() - new Date(iso).getTime();
  if (Number.isNaN(elapsed) || elapsed < HOUR) return "há pouco";
  if (elapsed < DAY) {
    const hours = Math.floor(elapsed / HOUR);
    return hours === 1 ? "há 1 hora" : `há ${hours} horas`;
  }
  const days = Math.floor(elapsed / DAY);
  return days === 1 ? "há 1 dia" : `há ${days} dias`;
}

/** The day a refused person may ask again: thirty days after the refusal. */
export function retryDate(now: Date): string {
  return dateText(new Date(now.getTime() + 30 * DAY).toISOString());
}

/** People the Pessoas list shows: those with access or suspended. Pending and refused people wait in Pedidos. */
export function listedPeople(users: AdminUser[]): AdminUser[] {
  return users.filter((user) => user.status === "active" || user.status === "suspended");
}

/** True when this person is the only active owner, so the API would refuse to change or suspend them. */
export function isLastOwner(person: AdminUser, users: AdminUser[]): boolean {
  const activeOwners = users.filter((user) => user.role === "owner" && user.status === "active");
  return person.role === "owner" && person.status === "active" && activeOwners.length === 1;
}

/** The status word as the approved list writes it: it agrees with the person in the telas (Titular ativa, Membro ativo, suspensa). */
function statusWord(user: AdminUser): string {
  if (user.status === "suspended") return "suspensa";
  return user.role === "owner" ? "ativa" : "ativo";
}

/** "Titular · ativa" style text of the Papel e situação column. */
export function roleAndStatus(user: AdminUser): string {
  return `${roleLabel(user.role)} · ${statusWord(user)}`;
}

export type PersonChange = "role" | "suspend" | "reactivate";

/** Whether the change makes sense for the person as they are now: only a suspended person is reactivated, and only an active one changes role or is suspended. */
export function changeApplies(change: PersonChange, user: AdminUser): boolean {
  return change === "reactivate" ? user.status === "suspended" : user.status === "active";
}

/** What the API is asked to store for each change. Role and status are always sent together. */
export function changeBody(change: PersonChange, user: AdminUser): Pick<AdminUser, "role" | "status"> {
  if (change === "suspend") return { role: user.role, status: "suspended" };
  if (change === "reactivate") return { role: user.role, status: "active" };
  return { role: user.role === "owner" ? "member" : "owner", status: user.status };
}

export type InviteState = { kind: "open" | "used" | "expired" | "revoked"; text: string };

/** What an invitation is now, in the words of the approved list. Revoked wins over used, used over expired. */
export function inviteState(invite: Invite, now: Date): InviteState {
  if (invite.revoked_at) return { kind: "revoked", text: `Revogado em ${dateText(invite.revoked_at)}` };
  if (invite.used_at) return { kind: "used", text: `Usado em ${dateText(invite.used_at)}` };
  if (new Date(invite.expires_at).getTime() <= now.getTime()) return { kind: "expired", text: `Expirado em ${dateText(invite.expires_at)}` };
  return { kind: "open", text: `Aberto até ${dateText(invite.expires_at)}` };
}

/** The link the owner shares. The secret stays in the fragment so no server log keeps it. */
export function inviteLink(origin: string, credential: string): string {
  return `${origin}/app/acesso/convite#${credential}`;
}

/** Keys that can still make requests, newest holder first by name. */
export function activeHeldKeys(keys: HeldKey[], now: Date): HeldKey[] {
  return keys.filter((key) => key.revoked_at === null && new Date(key.expires_at).getTime() > now.getTime());
}

export type KeyLimits = { requests_per_minute: number; requests_per_day: number; files_per_hour: number };

/** The most the API accepts for each limit. */
export const limitCeilings: KeyLimits = { requests_per_minute: 600, requests_per_day: 100_000, files_per_hour: 300 };

/** Read a whole number typed the Brazilian way ("10.000"). Null when it is not one. */
export function parseCount(text: string): number | null {
  const digits = text.trim().replaceAll(".", "");
  return /^\d+$/.test(digits) ? Number(digits) : null;
}

/** Turn the three typed limits into numbers, or a message saying which one is wrong. */
export function readLimits(typed: Record<keyof KeyLimits, string>): { ok: true; limits: KeyLimits } | { ok: false; message: string } {
  const names: Record<keyof KeyLimits, string> = { requests_per_minute: "Consultas por minuto", requests_per_day: "Consultas por dia", files_per_hour: "Arquivos por hora" };
  const limits: Partial<KeyLimits> = {};
  for (const field of Object.keys(names) as (keyof KeyLimits)[]) {
    const value = parseCount(typed[field]);
    const ceiling = limitCeilings[field];
    if (value === null || value < 1 || value > ceiling) {
      return { ok: false, message: `${names[field]}: use um número inteiro de 1 a ${ceiling.toLocaleString("pt-BR")}.` };
    }
    limits[field] = value;
  }
  return { ok: true, limits: limits as KeyLimits };
}

/** The key's holder and last use, for the Validade e uso column. */
export function keyValidityAndUse(key: ApiKey): string[] {
  const used = key.last_used_at ? `Usada em ${dateTimeText(key.last_used_at)}` : "Ainda não usada";
  return [`Até ${dateText(key.expires_at)}`, used];
}

/** Names the history needs to turn identifiers into people, invitations and keys. */
export type AuditDirectory = { people: Map<string, AdminUser>; peopleKnown: boolean; invites: Map<string, Invite>; keys: Map<string, HeldKey> };

/** `users` is null when the people list could not be read: sentences then do not claim anyone was erased. */
export function auditDirectory(users: AdminUser[] | null, invites: Invite[], keys: HeldKey[]): AuditDirectory {
  return {
    people: new Map((users ?? []).map((user) => [user.id, user])),
    peopleKnown: users !== null,
    invites: new Map(invites.map((invite) => [invite.id, invite])),
    keys: new Map(keys.map((key) => [key.id, key])),
  };
}

/** An invitation carries only an e-mail, so it is named by the person who has that address, or by the address itself. */
function inviteSubject(invite: Invite | undefined, directory: AuditDirectory): string {
  if (!invite?.email) return "link aberto";
  const holder = [...directory.people.values()].find((person) => person.email.toLowerCase() === invite.email?.toLowerCase());
  return holder ? sentenceName(holder.name) : invite.email;
}

function roleChanged(detail: AuditDetail): boolean {
  return detail.role_from !== undefined && detail.role_to !== undefined && detail.role_from !== detail.role_to;
}

/** The sentence for an account change when the log says what changed and we know the person, or null. */
function accountChangeSentence(actor: string, person: AdminUser | undefined, detail: AuditDetail | null | undefined): string | null {
  if (!detail || !person) return null;
  const name = sentenceName(person.name);
  if (detail.role_to !== undefined && roleChanged(detail)) return `${actor} tornou ${name} ${roleLabel(detail.role_to)}.`;
  if (detail.status_from === "active" && detail.status_to === "suspended") return `${actor} suspendeu o acesso de ${name}.`;
  if (detail.status_from === "suspended" && detail.status_to === "active") return `${actor} reativou o acesso de ${name}.`;
  return null;
}

/** The sentence for a request decision when the log names an applicant we know, or null. */
function requestSentence(actor: string, event: AuditEvent, directory: AuditDirectory): string | null {
  const applicantId = event.detail?.applicant_id;
  const applicant = applicantId ? directory.people.get(applicantId) : undefined;
  if (!applicant) return null;
  const name = sentenceName(applicant.name);
  if (event.action === "request.refused") return `${actor} recusou o pedido de ${name}.`;
  const role = event.detail?.role ? ` como ${roleLabel(event.detail.role)}` : "";
  return `${actor} aprovou o pedido de ${name}${role}.`;
}

/** One sentence for a recorded action. Identifiers are replaced by names where the account service lets us know them. */
export function auditSentence(event: AuditEvent, directory: AuditDirectory): string {
  const actor = directory.peopleKnown ? sentenceName(directory.people.get(event.actor_id)?.name) : "Alguém";
  const target = directory.people.get(event.target_id);
  const key = directory.keys.get(event.target_id);
  const invite = directory.invites.get(event.target_id);
  const keyName = key ? `a chave ${key.name}` : "uma chave";
  const sentences: Record<string, string> = {
    "account.create": `${actor} entrou pela primeira vez.`,
    "account.owner_granted": `${actor} recebeu o papel de Titular.`,
    "account.delete": `${actor} excluiu a própria conta.`,
    "account.change": accountChangeSentence(actor, target, event.detail) ?? `${actor} alterou a conta de ${directory.peopleKnown ? sentenceName(target?.name) : "outra pessoa"}.`,
    "request.create": `${actor} pediu acesso.`,
    "request.approved": requestSentence(actor, event, directory) ?? `${actor} aprovou um pedido de acesso.`,
    "request.refused": requestSentence(actor, event, directory) ?? `${actor} recusou um pedido de acesso.`,
    "request.cleanup": `O pedido recusado de ${actor} foi apagado após 90 dias.`,
    "invite.create": `${actor} criou um convite para ${inviteSubject(invite, directory)}.`,
    "invite.revoke": `${actor} revogou o convite de ${inviteSubject(invite, directory)}.`,
    "invite.accept": `${actor} aceitou um convite.`,
    "key.create": `${actor} criou uma chave.`,
    "key.rotate": `${actor} renovou ${keyName}.`,
    "key.revoke": `${actor} cancelou ${keyName}.`,
    "key.limits": `${actor} alterou os limites d${keyName}.`,
  };
  const sentence = sentences[event.action] ?? `${actor} fez uma ação registrada (${event.action}).`;
  return event.result === "success" ? sentence : `${sentence} A ação não foi concluída.`;
}

/** Actions that only refresh a stored name or e-mail say nothing a person needs to read. */
export function worthListing(event: AuditEvent): boolean {
  return event.action !== "account.refresh";
}
