import { spawn } from "node:child_process"
import type { ChildProcess } from "node:child_process"
import { chromium } from "playwright"
import type { Page, Request } from "playwright"

const serverPort = 3212
const vitePort = 5212
const appUrl = `http://localhost:${vitePort}/`
const runId = Date.now().toString(36)

type CheckOutcome = { readonly name: string; readonly passed: boolean; readonly detail: string }

const checkOutcomes: Array<CheckOutcome> = []

const startedProcesses: Array<ChildProcess> = []

const pause = (milliseconds: number) => new Promise<void>((resume) => setTimeout(resume, milliseconds))

const isListening = (port: number) =>
  fetch(`http://localhost:${port}/`).then(
    () => true,
    () => false,
  )

const waitUntil = async (description: string, condition: () => boolean | Promise<boolean>, timeoutMs = 10_000) => {
  const deadline = Date.now() + timeoutMs

  while (Date.now() < deadline) {
    if (await condition()) return

    await pause(100)
  }

  throw new Error(`timed out after ${timeoutMs} ms: ${description}`)
}

const startUnlessListening = async (port: number, pnpmArguments: ReadonlyArray<string>) => {
  if (await isListening(port)) return

  const childProcess = spawn("pnpm", pnpmArguments, {
    cwd: new URL("../../..", import.meta.url),
    env: { ...process.env, PORT: String(port) },
    detached: true,
    stdio: "ignore",
  })

  startedProcesses.push(childProcess)

  await waitUntil(`port ${port} listening`, () => isListening(port), 30_000)
}

const stopStartedProcesses = () => {
  for (const childProcess of startedProcesses) {
    if (childProcess.pid !== undefined) process.kill(-childProcess.pid)
  }
}

const check = async (name: string, runCheck: () => Promise<string>) => {
  try {
    checkOutcomes.push({ name, passed: true, detail: await runCheck() })
  } catch (failure) {
    checkOutcomes.push({ name, passed: false, detail: String(failure) })
  }
}

const isRpcUrl = (url: URL) => url.pathname.startsWith("/rpc")

const isSyncStreamRequest = (request: Request) =>
  isRpcUrl(new URL(request.url())) &&
  (request.postData() ?? "").includes('"tag":"AppSync"') &&
  !(request.postData() ?? "").includes('"latestVersionsOf"')

const trackSyncStreams = (page: Page) => {
  const openSyncStreams = new Set<Request>()

  page.on("request", (request) => {
    if (isSyncStreamRequest(request)) openSyncStreams.add(request)
  })
  page.on("requestfinished", (request) => openSyncStreams.delete(request))
  page.on("requestfailed", (request) => openSyncStreams.delete(request))

  return openSyncStreams
}

const noteButton = (page: Page, title: string) =>
  page.getByRole("list", { name: "Notes" }).getByRole("button", { name: title, exact: true })

const waitForNote = (page: Page, title: string) => noteButton(page, title).waitFor({ timeout: 10_000 })

const addNote = async (page: Page, title: string) => {
  await page.getByRole("textbox", { name: "New note title" }).fill(title)
  await page.getByRole("textbox", { name: "New note title" }).press("Enter")
}

const openApp = async (page: Page) => {
  await page.goto(appUrl)
  await page.getByRole("heading", { name: "Notes" }).waitFor({ timeout: 10_000 })
}

await startUnlessListening(serverPort, ["--filter", "rowcast-example-notes", "server"])

await startUnlessListening(vitePort, ["--filter", "rowcast-example-notes-effect-ui", "dev"])

const browser = await chromium.launch()

try {
  const context = await browser.newContext()
  const tabA = await context.newPage()
  const tabB = await context.newPage()

  const openSyncStreamsPerTab = new Map([
    [tabA, trackSyncStreams(tabA)],
    [tabB, trackSyncStreams(tabB)],
  ])

  const openSyncStreamCounts = () => [...openSyncStreamsPerTab.values()].map((openSyncStreams) => openSyncStreams.size)

  const holdsOneStreamTogether = async () => {
    await waitUntil(
      "one open sync stream across the tabs",
      () => openSyncStreamCounts().reduce((sum, count) => sum + count, 0) === 1,
    ).catch((timeout: Error) => {
      throw new Error(`${timeout.message}; open sync streams per tab: ${openSyncStreamCounts().join(", ")}`)
    })
    await pause(2_000)

    const counts = openSyncStreamCounts()

    if (counts.reduce((sum, count) => sum + count, 0) !== 1)
      throw new Error(`open sync streams per tab: ${counts.join(", ")}`)

    return `open AppSync requests per tab (A, B): ${counts.join(", ")}`
  }

  await openApp(tabA)
  await openApp(tabB)

  const addedTitle = `Added in tab A ${runId}`
  const renamedTitle = `Renamed in tab B ${runId}`

  await check("1. a note added in tab A appears in tab B", async () => {
    await addNote(tabA, addedTitle)
    await waitForNote(tabB, addedTitle)

    return `tab B shows "${addedTitle}"`
  })

  await check("2. a rename in tab B appears in tab A", async () => {
    await noteButton(tabB, addedTitle).click()
    await tabB.getByRole("textbox", { name: "Note title", exact: true }).fill(renamedTitle)
    await tabB.getByRole("textbox", { name: "Note title", exact: true }).press("Enter")
    await waitForNote(tabA, renamedTitle)

    return `tab A shows "${renamedTitle}"`
  })

  await check("4a. only one tab holds the sync stream (before reload)", holdsOneStreamTogether)

  await check("3. after reloading tab A, the notes are shown from IndexedDB", async () => {
    const abortedRpcRequests: Array<string> = []

    await tabA.route(isRpcUrl, (route) => {
      abortedRpcRequests.push(route.request().postData() ?? "")

      return route.abort()
    })
    await tabA.reload()
    await waitForNote(tabA, renamedTitle)
    await tabA.unroute(isRpcUrl)

    return `tab A shows "${renamedTitle}" after a reload with its /rpc blocked (${abortedRpcRequests.length} requests aborted)`
  })

  await check("4b. only one tab holds the sync stream (after reload)", holdsOneStreamTogether)

  await check("5. after the tab that holds the stream closes, the other tab still receives a change", async () => {
    const streamHolder = (openSyncStreamsPerTab.get(tabA)?.size ?? 0) === 1 ? tabA : tabB
    const remainingTab = streamHolder === tabA ? tabB : tabA
    const remainingTabName = remainingTab === tabA ? "A" : "B"
    const remainingTabSyncStreams = openSyncStreamsPerTab.get(remainingTab) ?? new Set()

    await streamHolder.close()
    await waitUntil(`tab ${remainingTabName} opens the sync stream`, () => remainingTabSyncStreams.size === 1)

    const otherBrowserContext = await browser.newContext()
    const otherBrowserTab = await otherBrowserContext.newPage()
    const otherBrowserTitle = `Added in another browser ${runId}`

    await openApp(otherBrowserTab)
    await addNote(otherBrowserTab, otherBrowserTitle)
    await waitForNote(remainingTab, otherBrowserTitle)
    await otherBrowserContext.close()

    return `tab ${remainingTabName} took over the stream and shows "${otherBrowserTitle}", written in a separate browser context`
  })
} finally {
  await browser.close()
  stopStartedProcesses()
}

for (const checkOutcome of checkOutcomes) {
  console.log(`${checkOutcome.passed ? "PASS" : "FAIL"} ${checkOutcome.name}: ${checkOutcome.detail}`)
}

process.exitCode = checkOutcomes.every((checkOutcome) => checkOutcome.passed) ? 0 : 1
