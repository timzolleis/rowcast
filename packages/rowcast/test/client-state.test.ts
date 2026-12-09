import { expect, it } from "@effect/vitest"
import { HashMap, Option } from "effect"
import { emptyClientState, viewAudiencePair, requestForState, stateAfterMessage } from "../src/client/client-state.ts"
import type { ClientState, ClientView } from "../src/client/client-state.ts"
import { RowsFrame, SyncedRow, MutationsApplied } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"

const views: ReadonlyArray<ClientView> = [
  { name: "Notes", audienceName: "Organization", syncMode: "eager" },
  { name: "Documents", audienceName: "Batch", syncMode: "on-demand" },
]

const documentsInBatch = (batchId: string) => ({ viewName: "Documents", audienceKey: `Batch:${batchId}` })

const storedRows = (cursor: number) => ({ encodedRowPerId: new Map(), cursor: Option.some(SyncVersion.make(cursor)) })

const movingDocumentState: ClientState = {
  ...emptyClientState,
  confirmedRowsPerPairKey: HashMap.make(
    [viewAudiencePair(documentsInBatch("stored")), storedRows(4)],
    [viewAudiencePair(documentsInBatch("watched")), storedRows(7)],
  ),
  watchedAudienceKeys: ["Batch:watched"],
  pendingMutations: [
    {
      mutationId: "write_1",
      viewName: "Documents",
      editRows: (audienceKey, rowPerId) => rowPerId,
      touchedPairKeys: Option.none(),
      confirmedPairKeys: [],
    },
  ],
}

const watchedBatchFrame = RowsFrame.make({
  ...documentsInBatch("watched"),
  cursor: SyncVersion.make(8),
  resets: false,
  changed: [SyncedRow.make({ id: "document_1", row: { documentId: "document_1", text: "Moved" } })],
  removedIds: [],
  settledMutationIds: ["write_1"],
})

const mutationAppliedInBothBatches = MutationsApplied.make({
  mutations: [
    { mutationId: "write_1", changedViewAudiences: [documentsInBatch("stored"), documentsInBatch("watched")] },
  ],
})

it("a write settles without a frame for a stored audience nobody watches", () => {
  const finishedState = stateAfterMessage({ state: movingDocumentState, message: mutationAppliedInBothBatches, views })
  const confirmedState = stateAfterMessage({ state: finishedState, message: watchedBatchFrame, views })

  expect(finishedState.pendingMutations.map(({ mutationId }) => mutationId)).toEqual(["write_1"])
  expect(confirmedState.pendingMutations).toEqual([])
})

it("a write waits for every audience it touched that is watched", () => {
  const bothWatchedState: ClientState = {
    ...movingDocumentState,
    watchedAudienceKeys: ["Batch:watched", "Batch:stored"],
  }

  const finishedState = stateAfterMessage({ state: bothWatchedState, message: mutationAppliedInBothBatches, views })
  const confirmedState = stateAfterMessage({ state: finishedState, message: watchedBatchFrame, views })

  expect(confirmedState.pendingMutations.map(({ mutationId }) => mutationId)).toEqual(["write_1"])
})

it("the request sends cursors only for audiences that are eager or watched", () => {
  const request = requestForState({
    clientId: "client_1",
    state: movingDocumentState,
    watchedAudienceKeys: ["Batch:watched"],
    views,
  })

  expect(request.cursors).toEqual([{ ...documentsInBatch("watched"), cursor: 7 }])
  expect(request.unsettledMutationIds).toEqual(["write_1"])
})
