import { z } from "zod";
import { ACCESS_PATH } from "./account-routes";

/** Where each answer of the account API is shaped for the screens: validation happens here, at the boundary. */

const accessRequestSchema = z.object({
  state: z.enum(["pending", "approved", "refused"]),
  requested_at: z.string().nullable().optional(),
  can_request_at: z.string().nullable(),
});

/** The two roles, shared by the account and the audit detail. */
export const roleSchema = z.enum(["member", "owner"]);
export type Role = z.infer<typeof roleSchema>;

/** The two states an owner can put an admitted account in. */
export const availabilitySchema = z.enum(["active", "suspended"]);

/** Every state an account can be in. */
export const accountStatusSchema = z.enum(["pending", "active", "suspended", "refused", "deleted"]);

/** The caller's account as `GET /account-api/me` returns it. Unknown fields are ignored. */
export const personSchema = z.object({
  id: z.string().min(1),
  name: z.string(),
  email: z.string(),
  role: roleSchema,
  status: accountStatusSchema,
  access_request: accessRequestSchema.optional(),
});
export type Person = z.infer<typeof personSchema>;

/** The error body of every account route (`application/problem+json`). */
export const problemSchema = z.object({
  code: z.string(),
  status: z.number(),
  detail: z.string().optional(),
});

/** What a person with this account sees on the access screen, or the account area when admitted. */
export type AccessStage = "request" | "pending" | "refused" | "suspended" | "member" | "unavailable";

function waitIsRunning(person: Person, now: Date): boolean {
  const waitEnd = person.access_request?.can_request_at;
  return Boolean(waitEnd) && new Date(waitEnd as string).getTime() > now.getTime();
}

/** Decide the screen from the account and the clock. Pure, so every state can be tested without a browser. */
export function accessStage(person: Person): AccessStage {
  if (person.status === "active") return "member";
  if (person.status === "suspended") return "suspended";
  if (person.status === "deleted") return "unavailable";
  if (person.access_request?.state === "pending") return "pending";
  const refused = person.status === "refused" || person.access_request?.state === "refused";
  return refused ? "refused" : "request";
}

/** A refused person may ask again once the thirty-day wait is over. */
export function mayAskAgain(person: Person, now: Date): boolean {
  return !waitIsRunning(person, now);
}

/** Role names as the approved screens write them. */
export function roleLabel(role: Role): string {
  return role === "owner" ? "Titular" : "Membro";
}

const longDate = new Intl.DateTimeFormat("pt-BR", { dateStyle: "long", timeZone: "America/Sao_Paulo" });

/** "11 de janeiro de 2027" from an ISO instant; empty when the value is missing or not a date. */
export function dateText(iso: string | null | undefined): string {
  if (!iso) return "";
  const moment = new Date(iso);
  return Number.isNaN(moment.getTime()) ? "" : longDate.format(moment);
}

const clock = new Intl.DateTimeFormat("pt-BR", { hour: "2-digit", minute: "2-digit", hourCycle: "h23", timeZone: "America/Sao_Paulo" });

/** "12 de dezembro de 2026, às 10h30" from an ISO instant; empty when the value is not a date. */
export function dateTimeText(iso: string | null | undefined): string {
  const day = dateText(iso);
  if (!day || !iso) return "";
  const parts = clock.formatToParts(new Date(iso));
  const hour = parts.find((part) => part.type === "hour")?.value ?? "00";
  const minute = parts.find((part) => part.type === "minute")?.value ?? "00";
  return `${day}, às ${hour}h${minute}`;
}

const shortDay = new Intl.DateTimeFormat("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", timeZone: "America/Sao_Paulo" });

/** "12/12/2026" from an ISO instant; empty when the value is missing or not a date. */
export function shortDate(iso: string | null | undefined): string {
  const moment = new Date(iso ?? "");
  return Number.isNaN(moment.getTime()) ? "" : shortDay.format(moment);
}

/** Only pages of the account area may be a sign-in destination, so the sign-in link cannot send people elsewhere. */
export function signInDestination(requested: string | null | undefined): string {
  const fallback = ACCESS_PATH;
  if (!requested || !requested.startsWith("/app/") || requested.startsWith("//") || requested.includes("\\") || /[\r\n]/.test(requested)) return fallback;
  return requested;
}

/** The platform's sign-in address. It signs the person in and returns to the relative path in `rd`. */
export function signInAddress(destination: string): string {
  return `/oauth2/start?rd=${encodeURIComponent(signInDestination(destination))}`;
}

/** The platform's sign-out address, when one is configured: a site path or an https address. */
export function signOutAddress(configured: string | undefined): string | null {
  if (!configured) return null;
  if (configured.startsWith("/") && !configured.startsWith("//")) return configured;
  try {
    return new URL(configured).protocol === "https:" ? configured : null;
  } catch {
    return null;
  }
}

/** The invitation secret from the link's fragment, which never reaches a server log. */
export function inviteCredential(fragment: string): string | null {
  const value = fragment.replace(/^#/, "");
  return value.length > 0 && value.length <= 1024 && !/\s/.test(value) ? value : null;
}

/** A failure the screen can show: what happened and what to do, in one text. */
export type Failure = { code: string; message: string };

const failureTexts: Record<string, string> = {
  not_admitted: "Esta conta não pode fazer isso agora. Se o acesso foi suspenso ou o e-mail não foi confirmado no Google, fale com o titular.",
  conflict: "Já existe um pedido em análise ou um pedido recusado há menos de 30 dias. Abra o acesso para ver a situação do seu pedido.",
  last_owner: "Você é a última titular. Defina outra pessoa como Titular antes de excluir sua conta.",
  not_found: "Este convite não está mais disponível. Ele pode ter sido usado, vencido ou cancelado. Peça um novo ao titular.",
  session_ended: "Sua sessão terminou. Entre de novo para continuar.",
  unexpected_answer: "O serviço de conta respondeu de um jeito inesperado. Tente de novo em instantes.",
  invalid_request: "O texto enviado não foi aceito. Revise e tente de novo.",
  origin_refused: "Esta página não está no endereço oficial do Cruzeiro. Abra o site pelo endereço oficial e tente de novo.",
  database_unavailable: "O serviço de conta está indisponível. Tente de novo em instantes.",
  identity_keys_unavailable: "O serviço de conta está indisponível. Tente de novo em instantes.",
};

/** Messages a screen supplies for the codes whose meaning depends on what it was doing. */
export type FailureTexts = Partial<Record<string, string>>;

/** Turn an API problem code into a message in the site's language. Unknown codes get the generic text. */
export function failureFor(code: string, texts: FailureTexts = {}): Failure {
  return { code, message: texts[code] ?? failureTexts[code] ?? "Não foi possível concluir agora. Tente de novo e, se continuar, fale com o titular." };
}

/** The request never got an answer. */
export const connectionFailure: Failure = {
  code: "connection",
  message: "Não foi possível falar com o serviço de conta. Confira sua conexão e tente de novo.",
};

/** Public: anyone holding the invitation link can read this; it does not use the invitation. */
export const invitePreviewSchema = z.object({ inviter_name: z.string().min(1), role: roleSchema, expires_at: z.string() });
export type InvitePreview = z.infer<typeof invitePreviewSchema>;

/** The invitation's subtitle: names the inviter when the preview is known, otherwise says it in general words. */
export function inviteSubtitle(preview: InvitePreview | null): string {
  return preview ? `${preview.inviter_name} convidou você para participar como Membro.` : "Um titular convidou você para participar como Membro.";
}

/** The invitation's validity line, with its last day when the preview is known and readable. */
export function inviteValidity(preview: InvitePreview | null): string {
  const lastDay = preview ? dateText(preview.expires_at) : "";
  return lastDay ? `Convite de uso único, válido por 7 dias, até ${lastDay}.` : "Convite de uso único, válido por 7 dias.";
}

/** The pending screen's subtitle: when the request was sent, if the API said so. */
export function requestSentText(requestedAt: string | null | undefined): string {
  const day = dateText(requestedAt);
  return day ? `Seu pedido foi enviado em ${day}.` : "Seu pedido foi enviado.";
}
