import { spawn } from "node:child_process"
import type { ChildProcess } from "node:child_process"
import { fileURLToPath } from "node:url"
import { chromium } from "playwright"
import type { BrowserContext, Page, Request } from "playwright"

const serverUrl = "http://localhost:3211"
const appUrl = "http://localhost:5211"
const exampleDirectory = fileURLToPath(new URL("..", import.meta.url))
const repositoryDirectory = fileURLToPath(new URL("../../..", import.meta.url))
const runId = Date.now().toString(36)
const waitTimeout = 10_000

const startedProcesses: Array<ChildProcess> = []
const checkOutcomes: Array<{ readonly point: string; readonly passed: boolean; readonly detail: string }> = []
const pageMessages: Array<string> = []

const isListening = (url: string) =>
  fetch(url).then(
    () => true,
    () => false,
  )

const waitUntil = async (condition: () => Promise<boolean> | boolean, description: string) => {
  const deadline = Date.now() + waitTimeout

  while (Date.now() < deadline) {
    if (await condition()) return

    await new Promise((resolveDelay) => setTimeout(resolveDelay, 100))
  }

  throw new Error(`timed out waiting for ${description}`)
}

const startUnlessListening = async (
  url: string,
  command: { readonly arguments: ReadonlyArray<string>; readonly directory: string; readonly port: string },
) => {
  if (await isListening(url)) {
    console.log(`using the running ${url}`)

    return
  }

  const startedProcess = spawn("pnpm", command.arguments, {
    cwd: command.directory,
    env: { ...process.env, PORT: command.port },
    detached: true,
    stdio: "ignore",
  })

  startedProcesses.push(startedProcess)
  await waitUntil(() => isListening(url), `${url} to listen`)
  console.log(`started ${url}`)
}

const stopStartedProcesses = () => {
  for (const startedProcess of startedProcesses) {
    if (startedProcess.pid !== undefined) process.kill(-startedProcess.pid, "SIGTERM")
  }
}

const check = async (point: string, runCheck: () => Promise<string>) => {
  try {
    checkOutcomes.push({ point, passed: true, detail: await runCheck() })
  } catch (error) {
    checkOutcomes.push({ point, passed: false, detail: error instanceof Error ? error.message : String(error) })
  }
}

const isSyncStreamRequest = (request: Request) =>
  new URL(request.url()).pathname.startsWith("/rpc") &&
  (request.postData() ?? "").includes('"tag":"AppSync"') &&
  !(request.postData() ?? "").includes('"latestVersionsOf"')

const trackSyncStreams = (context: BrowserContext) => {
  const streamPagePerRequest = new Map<Request, Page>()
  const streamCounts = { opened: 0, mostOpenAtOnce: 0 }
  const openStreamTabs = () => [...streamPagePerRequest.values()].filter((streamPage) => !streamPage.isClosed())

  context.on("request", (request) => {
    if (!isSyncStreamRequest(request)) return

    streamPagePerRequest.set(request, request.frame().page())
    streamCounts.opened += 1
    streamCounts.mostOpenAtOnce = Math.max(streamCounts.mostOpenAtOnce, openStreamTabs().length)
  })

  context.on("requestfinished", (request) => streamPagePerRequest.delete(request))
  context.on("requestfailed", (request) => streamPagePerRequest.delete(request))

  return { openStreamTabs, streamCounts }
}

const recordPageMessages = (page: Page, tabName: string) => {
  page.on("console", (message) => {
    if (message.type() === "error" || message.type() === "warning") {
      pageMessages.push(`[${tabName}] ${message.type()}: ${message.text()}`)
    }
  })

  page.on("pageerror", (pageError) => pageMessages.push(`[${tabName}] page error: ${pageError.message}`))
}

const noteTitle = (page: Page, title: string) =>
  page.getByRole("list", { name: "Notes" }).getByRole("button", { name: title, exact: true })

const addNoteIn = async (page: Page, title: string) => {
  await page.getByLabel("New note").fill(title)
  await page.getByRole("button", { name: "Add", exact: true }).click()
}

const renameNoteIn = async (page: Page, title: string, newTitle: string) => {
  await noteTitle(page, title).click()
  await page.getByLabel("Note title").fill(newTitle)
  await page.getByLabel("Note title").press("Enter")
}

const showsNote = (page: Page, title: string) => noteTitle(page, title).waitFor({ timeout: waitTimeout })

const settle = () => new Promise((resolveDelay) => setTimeout(resolveDelay, 1500))

const openNotesPage = async (context: BrowserContext, tabName: string) => {
  const page = await context.newPage()

  recordPageMessages(page, tabName)
  await page.goto(appUrl)
  await page.getByLabel("New note").waitFor({ timeout: waitTimeout })

  return page
}

const runChecks = async () => {
  const browser = await chromium.launch()
  const context = await browser.newContext()
  const syncStreams = trackSyncStreams(context)
  const { openStreamTabs } = syncStreams
  const tabA = await openNotesPage(context, "A")
  const tabB = await openNotesPage(context, "B")
  const tabName = (page: Page) => (page === tabA ? "A" : page === tabB ? "B" : "other")
  const addedTitle = `Added in A ${runId}`
  const renamedTitle = `Renamed in B ${runId}`

  await check("1. a note added in tab A appears in tab B", async () => {
    await addNoteIn(tabA, addedTitle)
    await showsNote(tabB, addedTitle)

    return `"${addedTitle}" shown in B`
  })

  await check("2. a rename in tab B appears in tab A", async () => {
    await renameNoteIn(tabB, addedTitle, renamedTitle)
    await showsNote(tabA, renamedTitle)

    return `"${renamedTitle}" shown in A`
  })

  await check("2b. tab B's rename is confirmed: a later rename by another client replaces it in B", async () => {
    const otherBrowserContext = await browser.newContext()
    const otherClientTab = await openNotesPage(otherBrowserContext, "other client")
    const otherClientTitle = `Renamed by another client ${runId}`

    await renameNoteIn(otherClientTab, renamedTitle, otherClientTitle)
    await showsNote(tabB, otherClientTitle)
    await renameNoteIn(otherClientTab, otherClientTitle, renamedTitle)
    await showsNote(tabB, renamedTitle)
    await otherBrowserContext.close()

    return `B shows "${otherClientTitle}", then "${renamedTitle}" again`
  })

  await check("4. only one tab holds the sync stream", async () => {
    await settle()

    const streamTabs = openStreamTabs().map(tabName)

    if (streamTabs.length !== 1) throw new Error(`open AppSync requests per tab: [${streamTabs.join(", ")}]`)

    return `one open AppSync request, in tab ${streamTabs.join("")}`
  })

  await check("3. after reloading tab A, the notes are shown from IndexedDB", async () => {
    await tabA.route("**/rpc", (route) => route.abort())
    await tabA.reload()
    await showsNote(tabA, renamedTitle)
    await tabA.unroute("**/rpc")

    return `"${renamedTitle}" shown after reload while A's /rpc requests were aborted`
  })

  await check("4b. still one stream after the reload", async () => {
    await settle()

    const streamTabs = openStreamTabs().map(tabName)

    if (streamTabs.length !== 1) throw new Error(`open AppSync requests per tab: [${streamTabs.join(", ")}]`)

    return `one open AppSync request, in tab ${streamTabs.join("")}`
  })

  await check("6. a failed write shows an error and drops its optimistic row", async () => {
    const followerTab = openStreamTabs().includes(tabA) ? tabB : tabA
    const refusedTitle = `Refused ${runId}`

    await followerTab.route("**/rpc/**", (route) =>
      (route.request().postData() ?? "").includes('"tag":"AddNote"') ? route.abort() : route.continue(),
    )

    await addNoteIn(followerTab, refusedTitle)
    await followerTab.getByRole("alert").filter({ hasText: refusedTitle }).waitFor({ timeout: waitTimeout })
    await noteTitle(followerTab, refusedTitle).waitFor({ state: "detached", timeout: waitTimeout })
    await followerTab.unrouteAll()

    return `tab ${tabName(followerTab)} shows the error and no longer lists "${refusedTitle}"`
  })

  await check("5. after closing the tab that holds the stream, the other tab still receives a change", async () => {
    const leaderTab = openStreamTabs()[0]

    if (leaderTab === undefined) throw new Error("no tab holds the stream")

    const remainingTab = leaderTab === tabA ? tabB : tabA
    const leaderTabName = tabName(leaderTab)
    const remainingTabName = tabName(remainingTab)

    await leaderTab.close()
    await waitUntil(() => openStreamTabs().includes(remainingTab), `tab ${remainingTabName} to open the stream`)

    const otherBrowserContext = await browser.newContext()
    const otherClientTab = await openNotesPage(otherBrowserContext, "other client")
    const otherClientTitle = `Added by another client ${runId}`

    await addNoteIn(otherClientTab, otherClientTitle)
    await showsNote(remainingTab, otherClientTitle)
    await otherBrowserContext.close()

    return `closed ${leaderTabName}; ${remainingTabName} opened the stream and shows "${otherClientTitle}" from another browser context`
  })

  await check("4c. never more than one stream open at once in this browser context", async () => {
    const { opened, mostOpenAtOnce } = syncStreams.streamCounts

    if (mostOpenAtOnce > 1) throw new Error(`${mostOpenAtOnce} AppSync requests were open at once`)

    return `${opened} AppSync requests over the run, at most ${mostOpenAtOnce} open at once`
  })

  await browser.close()
}

try {
  await startUnlessListening(serverUrl, {
    arguments: ["--filter", "rowcast-example-notes", "server"],
    directory: repositoryDirectory,
    port: "3211",
  })

  await startUnlessListening(appUrl, { arguments: ["run", "dev"], directory: exampleDirectory, port: "5211" })
  await runChecks()
} finally {
  stopStartedProcesses()
}

for (const checkOutcome of checkOutcomes) {
  console.log(`${checkOutcome.passed ? "pass" : "FAIL"}  ${checkOutcome.point}: ${checkOutcome.detail}`)
}

if (pageMessages.length > 0) console.log(`\nbrowser console:\n${pageMessages.join("\n")}`)

if (checkOutcomes.some((checkOutcome) => !checkOutcome.passed)) process.exitCode = 1
