import { Hash, Schema } from "effect"

/**
 * `name` with a hash of every view's name and stored row schema. A deploy that changes a row schema gets another
 * store, so it never reads rows an earlier version stored, and its tabs share no stream with tabs still on that version.
 */
export const syncStoreName = (
  sync: { readonly views: ReadonlyArray<{ readonly name: string; readonly row: Schema.Constraint }> },
  name: string,
): string => {
  const storedRowPerView = sync.views.map((view) => [view.name, Schema.toJsonSchemaDocument(view.row)])
  const rowSchemaHash = Hash.string(JSON.stringify(storedRowPerView)) >>> 0

  return `${name}-${rowSchemaHash.toString(36)}`
}
