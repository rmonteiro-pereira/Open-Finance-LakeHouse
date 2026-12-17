import { readList, submit, submitForAnswer, type Answer, type AccountFetch, type ListRead, type Outcome } from "./account-client";
import { issuedKeySchema, keySchema, MAX_ACTIVE_KEYS, type ApiKey, type IssuedKey, type Scope, type Validity } from "./keys";

const keyTexts = {
  conflict: `Você já tem ${MAX_ACTIVE_KEYS} chaves ativas. Cancele uma chave que não usa mais para criar ou renovar outra.`,
  not_found: "Esta chave não está mais disponível. Ela pode ter sido cancelada ou ter vencido.",
  not_admitted: "Apenas membros com acesso ativo têm chaves. Veja a situação do seu acesso na página Acesso.",
  invalid_request: "Os dados da chave não foram aceitos. Revise o nome e as permissões.",
};

/** All of the signed-in person's keys, including canceled and expired ones. */
export function listKeys(fetcher: AccountFetch): Promise<ListRead<ApiKey>> {
  return readList(fetcher, "/keys", keySchema, keyTexts);
}

/** Create a key. The answer carries the only copy of the credential. */
export function createKey(fetcher: AccountFetch, name: string, scopes: Scope[], validityDays: Validity): Promise<Answer<IssuedKey>> {
  return submitForAnswer(fetcher, "/keys", "POST", { name: name.trim(), scopes, validity_days: validityDays }, issuedKeySchema, keyTexts);
}

/** Replace a key with a new one of the same permissions; the old one works for `overlapHours` more. */
export function renewKey(fetcher: AccountFetch, id: string, overlapHours: number): Promise<Answer<IssuedKey>> {
  return submitForAnswer(fetcher, `/keys/${encodeURIComponent(id)}/rotate`, "POST", { overlap_hours: overlapHours }, issuedKeySchema, keyTexts);
}

/** Cancel a key for good. */
export function cancelKey(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/keys/${encodeURIComponent(id)}`, "DELETE", undefined, keyTexts);
}
