import { expect, it } from "@effect/vitest"
import { HashMap, Option } from "effect"
import {
  emptyClientState,
  viewAudiencePair,
  requestForState,
  stateAfterMessage,
  stateAfterSend,
} from "../src/client/client-state.ts"
import type { ClientState, ClientView } from "../src/client/client-state.ts"
import { RowsFrame, SyncedRow, LatestVersions } from "../src/sync-message.ts"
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
      settlesAt: Option.none(),
    },
  ],
}

const watchedBatchFrame = RowsFrame.make({
  ...documentsInBatch("watched"),
  cursor: SyncVersion.make(8),
  resets: false,
  changed: [SyncedRow.make({ id: "document_1", row: { documentId: "document_1", text: "Moved" } })],
  removedIds: [],
})

const versionsAfterMove = LatestVersions.make({
  versions: [
    { ...documentsInBatch("stored"), version: SyncVersion.make(5) },
    { ...documentsInBatch("watched"), version: SyncVersion.make(8) },
  ],
})

const pendingMutationIds = (state: ClientState) => state.pendingMutations.map(({ mutationId }) => mutationId)

const sentState = (state: ClientState) =>
  stateAfterSend({ state, mutationId: "write_1", latestVersions: versionsAfterMove, views })

it("a write settles without a frame for a stored audience nobody watches", () => {
  const settledState = stateAfterMessage({ state: sentState(movingDocumentState), message: watchedBatchFrame, views })

  expect(pendingMutationIds(sentState(movingDocumentState))).toEqual(["write_1"])
  expect(pendingMutationIds(settledState)).toEqual([])
})

it("a write whose frame came before its versions settles as soon as they are known", () => {
  const frameFirstState = stateAfterMessage({ state: movingDocumentState, message: watchedBatchFrame, views })

  expect(pendingMutationIds(frameFirstState)).toEqual(["write_1"])
  expect(pendingMutationIds(sentState(frameFirstState))).toEqual([])
})

it("a write waits for every audience of its view that is watched", () => {
  const bothWatchedState: ClientState = {
    ...movingDocumentState,
    watchedAudienceKeys: ["Batch:watched", "Batch:stored"],
  }

  const watchedBatchState = stateAfterMessage({ state: sentState(bothWatchedState), message: watchedBatchFrame, views })

  expect(pendingMutationIds(watchedBatchState)).toEqual(["write_1"])
})

it("the request sends cursors only for audiences that are eager or watched", () => {
  const request = requestForState({
    state: movingDocumentState,
    watchedAudienceKeys: ["Batch:watched"],
    views,
  })

  expect(request.cursors).toEqual([{ ...documentsInBatch("watched"), cursor: 7 }])
})
