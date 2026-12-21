import { Array, Data, Option } from "effect"

export type RowSelection = Data.TaggedEnum<{
  RowsWithIds: { readonly ids: ReadonlyArray<string> }
  RowsPage: { readonly lastId: Option.Option<string>; readonly limit: number }
}>

export const RowSelection = Data.taggedEnum<RowSelection>()

/**
 * A page whose end the view states itself. `list` can return one for a `RowsPage` instead of an array, which counts as
 * the last page when it is shorter than the limit. `nextPageAfter` is the `lastId` of the next page, none on the last.
 */
export class ViewPage<Row> extends Data.TaggedClass("ViewPage")<{
  readonly rows: ReadonlyArray<Row>
  readonly nextPageAfter: Option.Option<string>
}> {}

export const viewPageFromRows = <Row>(input: {
  readonly rows: ReadonlyArray<Row>
  readonly selection: RowSelection
  readonly id: (viewRow: Row) => string
}): ViewPage<Row> => {
  const { rows, selection, id } = input

  return new ViewPage({
    rows,
    nextPageAfter: RowSelection.$match(selection, {
      RowsWithIds: () => Option.none(),
      RowsPage: ({ limit }) => (rows.length < limit ? Option.none() : Option.map(Array.last(rows), id)),
    }),
  })
}
