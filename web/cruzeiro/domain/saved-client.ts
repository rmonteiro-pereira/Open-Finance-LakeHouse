import { readList, submit, submitForAnswer, type Answer, type AccountFetch, type ListRead, type Outcome } from "./account-client";
import { followedSeriesSchema, MAX_FOLLOWED_SERIES, MAX_SAVED_COMPARISONS, savedComparisonSchema, type FollowedSeries, type SavedComparison } from "./saved";

const followTexts = {
  conflict: `Limite de ${MAX_FOLLOWED_SERIES} séries atingido. Pare de seguir uma série antes de adicionar outra.`,
  not_found: "Esta série ou ação não está disponível no Cruzeiro, então não dá para segui-la.",
  not_admitted: "Apenas membros com acesso ativo guardam séries. Veja a situação do seu acesso na página Acesso.",
};

const comparisonTexts = {
  conflict: `Limite de ${MAX_SAVED_COMPARISONS} comparações atingido. Exclua uma comparação antes de adicionar outra.`,
  not_found: "Uma das séries ou ações desta comparação não está disponível no Cruzeiro.",
  invalid_request: "A comparação não foi aceita. Use um nome de 1 a 120 caracteres e até 10 séries diferentes.",
  not_admitted: "Apenas membros com acesso ativo guardam comparações. Veja a situação do seu acesso na página Acesso.",
};

export function listFollowedSeries(fetcher: AccountFetch): Promise<ListRead<FollowedSeries>> {
  return readList(fetcher, "/followed-series", followedSeriesSchema, followTexts);
}

export function followSeries(fetcher: AccountFetch, series: string): Promise<Answer<FollowedSeries>> {
  return submitForAnswer(fetcher, "/followed-series", "POST", { series }, followedSeriesSchema, followTexts);
}

export function unfollowSeries(fetcher: AccountFetch, series: string): Promise<Outcome> {
  return submit(fetcher, `/followed-series/${encodeURIComponent(series)}`, "DELETE", undefined, followTexts);
}

export function listSavedComparisons(fetcher: AccountFetch): Promise<ListRead<SavedComparison>> {
  return readList(fetcher, "/saved-comparisons", savedComparisonSchema, comparisonTexts);
}

export type ComparisonDefinition = Pick<SavedComparison, "name" | "series" | "period" | "mode">;

export function saveComparison(fetcher: AccountFetch, definition: ComparisonDefinition): Promise<Answer<SavedComparison>> {
  return submitForAnswer(fetcher, "/saved-comparisons", "POST", definition, savedComparisonSchema, comparisonTexts);
}

export function deleteSavedComparison(fetcher: AccountFetch, id: string): Promise<Outcome> {
  return submit(fetcher, `/saved-comparisons/${encodeURIComponent(id)}`, "DELETE", undefined, comparisonTexts);
}
