// The Copom decisions that the rate pages mark and name, cached once per release.
import { cacheLife } from "next/cache";
import type { CopomDecision } from "../cruzeiro/domain/copom-decisions";
import { readCopomDecisions } from "./snapshot";

/** The decisions of one release, in the order they came into force. A release from before their table has none. */
export async function getCopomDecisionsAt(manifestPath: string): Promise<CopomDecision[]> {
  "use cache";
  cacheLife("max");
  return readCopomDecisions(manifestPath);
}
