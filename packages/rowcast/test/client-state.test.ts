import { expect, it } from "@effect/vitest"
import { Option } from "effect"
import { emptyClientState, pairKey, requestForState, stateAfterMessage } from "../src/client/client-state.ts"
import type { ClientState, ClientView } from "../src/client/client-state.ts"
import { RowsFrame, SyncedRow, WritesFinished } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"

const views: ReadonlyArray<ClientView> = [
  { name: "Notes", audienceName: "Organization", syncMode: "eager" },
  { name: "Documents", audienceName: "Batch", syncMode: "on-demand" },
]

const documentsInBatch = (batchId: string) => ({ viewName: "Documents", audienceKey: `Batch:${batchId}` })

const storedRows = (cursor: number) => ({ encodedRowPerId: new Map(), cursor: Option.some(SyncVersion.make(cursor)) })

const movingDocumentState: ClientState = {
  ...emptyClientState,
  confirmedRowsPerPairKey: new Map([
    [pairKey(documentsInBatch("stored")), storedRows(4)],
    [pairKey(documentsInBatch("watched")), storedRows(7)],
  ]),
  watchCountPerAudienceKey: new Map([["Batch:watched", 1]]),
  pendingWrites: [
    {
      writeId: "write_1",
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
  confirmedWriteIds: ["write_1"],
})

const writeFinishedInBothBatches = WritesFinished.make({
  writes: [{ writeId: "write_1", changedViewAudiences: [documentsInBatch("stored"), documentsInBatch("watched")] }],
})

it("a write settles without a frame for a stored audience nobody watches", () => {
  const finishedState = stateAfterMessage({ state: movingDocumentState, message: writeFinishedInBothBatches, views })
  const confirmedState = stateAfterMessage({ state: finishedState, message: watchedBatchFrame, views })

  expect(finishedState.pendingWrites.map(({ writeId }) => writeId)).toEqual(["write_1"])
  expect(confirmedState.pendingWrites).toEqual([])
})

it("a write waits for every audience it touched that is watched", () => {
  const bothWatchedState: ClientState = {
    ...movingDocumentState,
    watchCountPerAudienceKey: new Map([
      ["Batch:watched", 1],
      ["Batch:stored", 1],
    ]),
  }

  const finishedState = stateAfterMessage({ state: bothWatchedState, message: writeFinishedInBothBatches, views })
  const confirmedState = stateAfterMessage({ state: finishedState, message: watchedBatchFrame, views })

  expect(confirmedState.pendingWrites.map(({ writeId }) => writeId)).toEqual(["write_1"])
})

it("the request sends cursors only for audiences that are eager or watched", () => {
  const request = requestForState({
    clientId: "client_1",
    state: movingDocumentState,
    watchedAudienceKeys: ["Batch:watched"],
    views,
  })

  expect(request.cursors).toEqual([{ ...documentsInBatch("watched"), cursor: 7 }])
  expect(request.unconfirmedWriteIds).toEqual(["write_1"])
})
