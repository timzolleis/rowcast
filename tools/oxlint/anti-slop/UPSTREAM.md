# Upstream

- Source: https://github.com/dmmulroy/anti-slop
- Commit: `13909c9e07590f5a85d93c62712259fe14a883f7` (2026-10-13)
- Copied from: `skills/install-anti-slop/assets/anti-slop/` with `skills/install-anti-slop/scripts/install.mjs`
- Installed: `tools/oxlint/anti-slop/index.ts` (`anti-slop`), `tools/oxlint/anti-slop/effect/index.ts` (`anti-slop-effect`)
- Configured in `.oxlintrc.json`; `@oxlint/plugins` pinned to the `oxlint` version.

## Local changes

- `rules/no-shape-in-symbol-names.ts`: skips JSX attribute names (`<Avatar shape="square">`); the prop belongs to the component, not the call site.
- `effect/rules/no-service-constructor-imports.ts`: skips type-only imports, and treats files under a `test/` folder as test code, not only `*.test.ts`.
- `rules/no-vague-names.ts`: ours, not upstream, after effect-ddd naming.md. Bans "Of" in declared names (variables, functions, type aliases, interfaces and enums), generic names (`data`, `result`, `prev`, `before`, `row`, `rows`, `changed`, …; also as an element of an array pattern, `const [row] = …`), a type-system word in a type, interface, enum or type parameter name (`Union`, `Tuple`, `Generic`, `Mapped`, `Intersection`: name what the type holds in the domain, `EncodedFieldInputKey`, not `UnionMemberKey`), the word "live" in a variable, function, type, interface, enum or class name, and in a method name wherever it is written (a port's type, a class, an object literal such as a test fake) (the normal state is unnamed: `findDeviceById`, `findDeletedDeviceById`; `liveSync`, `useLiveQuery` and `timeToLive` are other words; an object key that isn't a function is not checked, since a library names it: `PgliteClient.layer({ liveClient })`), and function names that start with `to`/`map` or end in a preposition (`For`, `From`, `To`, `By`, `With`, …): a translation is `<output>From<input>`. "AllOf" is one word, not a preposition: `AllOfFingerprint` is the domain's name for a fingerprint of several parts.
- `rules/infrastructure-only-in-live-layer.ts`: ours, not upstream, after effect-ddd Layout. In `application/` and `view/`, an `infrastructure/` import may be used only inside `static layer` (Effect's live variant), and never as a type.
- `rules/no-hand-written-tagged-union.ts`: ours, not upstream, after effect-ddd model.md. Reports a `_tag` member in a type literal: tagged types come from `Schema.TaggedUnion` / `Schema.TaggedStruct` or `Data.TaggedEnum`, never a hand-written `{ readonly _tag: "…" }`.

## License

MIT, Copyright (c) 2026 Dillon Mulroy: `LICENSE` in this folder. Upstream `63dbb09` (2026-11-20) changes only documentation; the rules here match it.
