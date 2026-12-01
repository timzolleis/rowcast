import { NodeRuntime } from "@effect/platform-node"
import { Console, Effect, Layer } from "effect"
import { notesServerLayer } from "./notes-server.ts"

const port = Number(process.env["PORT"] ?? 3210)

Layer.launch(notesServerLayer(port)).pipe(
  Effect.andThen(Effect.void),
  Effect.tapError(Console.error),
  Effect.provide(Layer.effectDiscard(Console.log(`notes server on http://localhost:${port}`))),
  NodeRuntime.runMain,
)
