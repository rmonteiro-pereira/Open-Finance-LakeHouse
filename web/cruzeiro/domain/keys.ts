import { z } from "zod";
import { dateText } from "./account";

/** One API key as `GET /account-api/keys` lists it. Only the id and the prefix are ever shown, never the secret. */
export const keySchema = z.object({
  id: z.string().min(1),
  name: z.string(),
  environment: z.enum(["dev", "live"]),
  scopes: z.array(z.enum(["catalog:read", "series:read", "files:read"])),
  created_at: z.string(),
  expires_at: z.string(),
  revoked_at: z.string().nullable(),
  previous_key_id: z.string().nullable(),
  last_used_at: z.string().nullable(),
  requests_per_minute: z.number(),
  requests_per_day: z.number(),
  files_per_hour: z.number(),
});
export type ApiKey = z.infer<typeof keySchema>;
export type Scope = ApiKey["scopes"][number];

/** A key just issued: its metadata and the full credential, which the API shows this once. */
export const issuedKeySchema = z.object({ key: keySchema, credential: z.string().min(1) });
export type IssuedKey = z.infer<typeof issuedKeySchema>;

/** The most active keys a person may hold. The API refuses an eleventh. */
export const MAX_ACTIVE_KEYS = 10;

/** Permissions in the order the approved screens list them, with their plain names and what each allows. */
export const scopeChoices: { scope: Scope; label: string; chip: string; help: string }[] = [
  { scope: "catalog:read", label: "Ver o catálogo", chip: "Ver o catálogo", help: "consultar as séries e seus detalhes." },
  { scope: "series:read", label: "Ler os valores das séries", chip: "Ler valores", help: "consultar as observações." },
  { scope: "files:read", label: "Baixar arquivos", chip: "Baixar arquivos", help: "obter os arquivos das tabelas." },
];

export const validityChoices = [90, 180, 365] as const;
export type Validity = (typeof validityChoices)[number];

/** How long the old key keeps working after a renewal, as the approved select lists it. */
export const overlapChoices: { hours: number; label: string }[] = [
  { hours: 0, label: "0 horas — parar agora" },
  { hours: 1, label: "1 hora" },
  { hours: 24, label: "24 horas — padrão" },
  { hours: 72, label: "3 dias" },
  { hours: 168, label: "7 dias" },
];
export const DEFAULT_OVERLAP_HOURS = 24;

/** Keys that can still make requests: not canceled and not expired. */
export function activeKeys(keys: ApiKey[], now: Date): ApiKey[] {
  return keys.filter((key) => key.revoked_at === null && new Date(key.expires_at).getTime() > now.getTime());
}

/** The part of a key that is safe to show: environment and id, never the secret. */
export function keyPrefix(key: Pick<ApiKey, "environment" | "id">): string {
  return `cz_${key.environment}_${key.id}`;
}

export function scopeChips(key: ApiKey): string[] {
  return scopeChoices.filter(({ scope }) => key.scopes.includes(scope)).map(({ chip }) => chip);
}

const thousands = new Intl.NumberFormat("pt-BR");

/** The three limits of a key, one per line, as the approved list writes them. */
export function limitLines(key: ApiKey): string[] {
  return [`${thousands.format(key.requests_per_minute)} por minuto`, `${thousands.format(key.requests_per_day)} por dia`, `${thousands.format(key.files_per_hour)} arquivos por hora`];
}

/** The default limits sentence of the create screen. */
export const defaultLimitsText = "Limites da chave: 60 consultas por minuto, 10.000 por dia e 30 arquivos por hora.";

const clock = new Intl.DateTimeFormat("pt-BR", { hour: "2-digit", minute: "2-digit", hourCycle: "h23", timeZone: "America/Sao_Paulo" });

/** "12 de dezembro de 2026, às 10h30", or "Ainda não usada" when the key was never used. */
export function lastUseText(iso: string | null): string {
  if (!iso) return "Ainda não usada";
  const moment = new Date(iso);
  if (Number.isNaN(moment.getTime())) return "Ainda não usada";
  const parts = clock.formatToParts(moment);
  const hour = parts.find((part) => part.type === "hour")?.value ?? "00";
  const minute = parts.find((part) => part.type === "minute")?.value ?? "00";
  return `${dateText(iso)}, às ${hour}h${minute}`;
}

/** The length of a key's validity in days, taken from its dates, for the renewal text. */
export function validityDays(key: ApiKey): number {
  return Math.round((new Date(key.expires_at).getTime() - new Date(key.created_at).getTime()) / 86_400_000);
}

/** "1 de 10 chaves em uso." for the list heading. */
export function usageText(active: number): string {
  return `${active} de ${MAX_ACTIVE_KEYS} chaves em uso.`;
}

/** What the create form may send: a name of 1 to 200 characters and at least one permission. Returns a message when something is missing. */
export function keyFormProblem(name: string, scopes: Scope[]): string | null {
  if (name.trim().length === 0) return "Dê um nome à chave antes de criá-la.";
  if (name.trim().length > 200) return "Use no máximo 200 caracteres no nome da chave.";
  if (scopes.length === 0) return "Escolha pelo menos uma permissão para a chave.";
  return null;
}
