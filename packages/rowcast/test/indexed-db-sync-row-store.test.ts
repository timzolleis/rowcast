import "fake-indexeddb/auto"
import { expect, it } from "@effect/vitest"
import { Context, Effect, Exit, Layer, Option } from "effect"
import { layerIndexedDb } from "../src/client/indexed-db-sync-row-store.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { SyncedRow } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"

const notesInOrganizationOne = { viewName: "Notes", audienceKey: "Organization:org_1" }

const noteRow = (noteId: string, title: string) => SyncedRow.make({ id: noteId, row: { noteId, title } })

const inDatabase = <Success, TestError>(databaseName: string, test: Effect.Effect<Success, TestError, SyncRowStore>) =>
  test.pipe(Effect.provide(layerIndexedDb(databaseName)))

const storedTitles = Effect.gen(function* () {
  const syncRowStore = yield* SyncRowStore
  const viewAudiences = yield* syncRowStore.loadViewAudiences

  return viewAudiences.map((stored) => ({
    viewName: stored.viewName,
    audienceKey: stored.audienceKey,
    cursor: Option.getOrNull(stored.cursor),
    ids: stored.syncedRows.map(({ id }) => id).toSorted(),
  }))
})

const saveNotes = (rowsChange: {
  readonly cursor: number
  readonly resets?: boolean
  readonly changed?: ReadonlyArray<SyncedRow>
  readonly removedIds?: ReadonlyArray<string>
}) =>
  Effect.flatMap(Effect.service(SyncRowStore), (syncRowStore) =>
    syncRowStore.saveRowsChange({
      ...notesInOrganizationOne,
      cursor: Option.some(SyncVersion.make(rowsChange.cursor)),
      resets: rowsChange.resets ?? false,
      changed: rowsChange.changed ?? [],
      removedIds: rowsChange.removedIds ?? [],
    }),
  )

it.effect("saved rows and their cursor are there when the database is opened again", () =>
  Effect.gen(function* () {
    yield* inDatabase(
      "reopened",
      saveNotes({ cursor: 3, changed: [noteRow("note_1", "One"), noteRow("note_2", "Two")] }),
    )

    const stored = yield* inDatabase(
      "reopened",
      Effect.flatMap(Effect.service(SyncRowStore), (store) => store.loadViewAudiences),
    )

    expect(stored).toEqual([
      {
        ...notesInOrganizationOne,
        cursor: Option.some(3),
        syncedRows: [noteRow("note_1", "One"), noteRow("note_2", "Two")],
      },
    ])
  }),
)

it.effect("a change replaces changed rows, deletes removed ones and moves the cursor", () =>
  inDatabase(
    "changed",
    Effect.gen(function* () {
      yield* saveNotes({ cursor: 3, changed: [noteRow("note_1", "One"), noteRow("note_2", "Two")] })
      yield* saveNotes({ cursor: 5, changed: [noteRow("note_3", "Three")], removedIds: ["note_1"] })

      expect(yield* storedTitles).toEqual([{ ...notesInOrganizationOne, cursor: 5, ids: ["note_2", "note_3"] }])
    }),
  ),
)

it.effect("a change that resets drops the rows stored before it, in that view and audience only", () =>
  inDatabase(
    "reset",
    Effect.gen(function* () {
      const syncRowStore = yield* SyncRowStore

      yield* saveNotes({ cursor: 3, changed: [noteRow("note_1", "One")] })

      yield* syncRowStore.saveRowsChange({
        viewName: "Notes",
        audienceKey: "Organization:org_2",
        cursor: Option.none(),
        resets: false,
        changed: [noteRow("note_9", "Nine")],
        removedIds: [],
      })

      yield* saveNotes({ cursor: 7, resets: true, changed: [noteRow("note_2", "Two")] })

      expect(yield* storedTitles).toEqual([
        { ...notesInOrganizationOne, cursor: 7, ids: ["note_2"] },
        { viewName: "Notes", audienceKey: "Organization:org_2", cursor: null, ids: ["note_9"] },
      ])
    }),
  ),
)

it.effect("a deleted view and audience leaves no rows behind", () =>
  inDatabase(
    "deleted",
    Effect.gen(function* () {
      const syncRowStore = yield* SyncRowStore

      yield* saveNotes({ cursor: 3, changed: [noteRow("note_1", "One")] })
      yield* syncRowStore.deleteViewAudience(notesInOrganizationOne)
      yield* saveNotes({ cursor: 4, changed: [noteRow("note_2", "Two")] })

      expect(yield* storedTitles).toEqual([{ ...notesInOrganizationOne, cursor: 4, ids: ["note_2"] }])
    }),
  ),
)

it.effect("the first claimed client id stays, whoever claims next", () =>
  Effect.gen(function* () {
    const claim = (candidateClientId: string) =>
      inDatabase(
        "client-id",
        Effect.flatMap(Effect.service(SyncRowStore), (store) => store.claimClientId(candidateClientId)),
      )

    expect([yield* claim("client_1"), yield* claim("client_2")]).toEqual(["client_1", "client_1"])
  }),
)

it.effect("rows are loaded by id, without the ones that are not stored", () =>
  inDatabase(
    "rows-with-ids",
    Effect.gen(function* () {
      const syncRowStore = yield* SyncRowStore

      yield* saveNotes({ cursor: 3, changed: [noteRow("note_1", "One"), noteRow("note_2", "Two")] })

      expect(yield* syncRowStore.loadRows({ ...notesInOrganizationOne, ids: ["note_2", "note_7"] })).toEqual([
        noteRow("note_2", "Two"),
      ])
    }),
  ),
)

const createLegacyDatabase = (databaseName: string) =>
  Effect.callback<void>((resume) => {
    const openRequest = indexedDB.open(databaseName, 1)

    openRequest.addEventListener("upgradeneeded", () => {
      const legacyDatabase = openRequest.result

      legacyDatabase.createObjectStore("meta")
      legacyDatabase.createObjectStore("viewAudiences", { keyPath: "key" })

      legacyDatabase
        .createObjectStore("rows", { keyPath: ["viewAudienceKey", "id"] })
        .createIndex("viewAudienceKey", "viewAudienceKey")
    })

    openRequest.addEventListener("success", () => {
      const legacyDatabase = openRequest.result
      const transaction = legacyDatabase.transaction(["meta", "viewAudiences", "rows"], "readwrite")
      const viewAudienceKey = "Notes\u0000Organization:org_1"

      transaction.objectStore("meta").put("client_legacy", "clientId")

      transaction.objectStore("viewAudiences").put({ key: viewAudienceKey, ...notesInOrganizationOne, cursor: 3 })

      transaction.objectStore("rows").put({ viewAudienceKey, id: "note_1", row: { noteId: "note_1", title: "One" } })

      transaction.addEventListener("complete", () => {
        legacyDatabase.close()
        resume(Effect.void)
      })
    })
  })

it.effect("a database written by the first store shape is upgraded: its rows stay, its client id is claimed anew", () =>
  Effect.gen(function* () {
    yield* createLegacyDatabase("legacy")

    yield* inDatabase(
      "legacy",
      Effect.gen(function* () {
        const syncRowStore = yield* SyncRowStore

        expect(yield* storedTitles).toEqual([{ ...notesInOrganizationOne, cursor: 3, ids: ["note_1"] }])
        expect(yield* syncRowStore.claimClientId("client_new")).toBe("client_new")
      }),
    )
  }),
)

it.effect("two tabs that claim a client id at once agree on one", () =>
  Effect.gen(function* () {
    const claim = (candidateClientId: string) =>
      inDatabase(
        "client-id-at-once",
        Effect.flatMap(Effect.service(SyncRowStore), (store) => store.claimClientId(candidateClientId)),
      )

    const claimedClientIds = yield* Effect.all([claim("client_1"), claim("client_2")], { concurrency: "unbounded" })

    expect(new Set(claimedClientIds).size).toBe(1)
  }),
)

it.effect("a saved change is visible to another tab as soon as the save returns", () =>
  Effect.gen(function* () {
    const otherTabContext = yield* Layer.build(layerIndexedDb("other-tab"))
    const otherTabStore = Context.get(otherTabContext, SyncRowStore)

    yield* inDatabase("other-tab", saveNotes({ cursor: 3, changed: [noteRow("note_1", "One")] }))

    expect(yield* otherTabStore.loadRows({ ...notesInOrganizationOne, ids: ["note_1"] })).toEqual([
      noteRow("note_1", "One"),
    ])
  }).pipe(Effect.scoped),
)

it.effect("a change that cannot be stored leaves the stored rows as they were", () =>
  inDatabase(
    "aborted",
    Effect.gen(function* () {
      yield* saveNotes({ cursor: 3, changed: [noteRow("note_1", "One")] })

      const uncloneableRow = SyncedRow.make({ id: "note_2", row: () => "Two" })
      const saveExit = yield* Effect.exit(saveNotes({ cursor: 5, resets: true, changed: [uncloneableRow] }))

      expect(Exit.isFailure(saveExit)).toBe(true)
      expect(yield* storedTitles).toEqual([{ ...notesInOrganizationOne, cursor: 3, ids: ["note_1"] }])
    }),
  ),
)
