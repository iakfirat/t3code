import { useAtomValue } from "@effect/atom-react";
import { RunId, ServerProviderUsageWindow } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";
import { AsyncResult, Atom } from "effect/reactivity";

// Local fork only: T3 stores no quota reading per turn, so the usage ledger on this Mac supplies it.
const LEDGER_URL = "http://127.0.0.1:47831/turn";
const TurnShares = Schema.Struct({ windows: Schema.Array(ServerProviderUsageWindow) });

const turnQuotaSharesAtom = Atom.family((runId: RunId) =>
  Atom.make(
    HttpClient.get(LEDGER_URL, { urlParams: { run: runId } }).pipe(
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      Effect.flatMap(HttpClientResponse.schemaBodyJson(TurnShares)),
      Effect.map((turn) => turn.windows),
      // T3's database and the provider's quota reading can both trail the end of the turn.
      Effect.filterOrFail((windows) => windows.length > 0),
      Effect.retry({ times: 4, schedule: Schedule.exponential("1 second", 3) }),
      Effect.provide(FetchHttpClient.layer),
    ),
  ).pipe(Atom.setIdleTTL("1 minute"), Atom.withLabel(`web-turn-quota-shares:${runId}`)),
);

/** Points of each subscription limit a finished turn used: null while asking, empty without a reading. */
export function useTurnQuotaShares(runId: RunId): readonly ServerProviderUsageWindow[] | null {
  const result = useAtomValue(turnQuotaSharesAtom(runId));
  if (AsyncResult.isSuccess(result)) return result.value;
  return AsyncResult.isFailure(result) ? [] : null;
}
