# Fixture Sources and Transcripts

Notes on the origin of messages captured from real browsers in `tests/fixtures/`.

## WebDriver BiDi (`tests/fixtures/bidi/`)

Captured from Firefox 157.0.1 on Ubuntu 24.04 (Phase 1 spike and Phase 10 smoke run):
- `get-tree.json`: reply to `browsingContext.getTree { maxDepth: 0 }`.
- `session-new.json`: successful reply to `session.new`.
- `session-new-busy.json`: error reply when a session is already active.
- `session-status-busy.json`: `session.status` returning `ready: false`.
- `event-load.json`: `browsingContext.load` event.
- `event-log-entry.json`: `log.entryAdded` event from a page console log.
- `get-tree-two-tabs.json` (0.1.3): `browsingContext.getTree { maxDepth: 0 }` with `about:home` and two
  tabs on the same local URL (`/inline`). `id` set to 0 (re-addressed by `fixture_for`).

## Firefox RDP (`tests/fixtures/rdp/`)

Captured from Firefox 157.0.1 on Ubuntu 24.04 (`--start-debugger-server ws:6000`, visible):
- `greeting.json`: root greeting on connect (`from: "root"`, `applicationType: "browser"`).
- `listTabs.json`: reply from `root` to `listTabs`.
- `getWatcher.json`: watcher form returned by `tabDescriptor.getWatcher`.
- `target-available.json`: `target-available-form` emitted by `watcher.watchTargets`.
- `target-destroyed.json`: `target-destroyed-form` emitted during target switch.
- `resources-sources.json`: `resources-available-array` carrying `source` items.
- `resources-thread-state-paused.json`: `resources-available-array` carrying `thread-state` paused.
- `resources-thread-state-resumed.json`: `resources-available-array` carrying `thread-state` resumed.
- `thread-state-paused.json`: `paused` notification directly from thread actor.
- `thread-state-resumed.json`: `resumed` notification directly from thread actor.
- `breakpoint-positions.json`: reply to `source.getBreakpointPositionsCompressed`.
- `frames.json`: reply to `thread.frames`.
- `evaluate-reply.json`: reply to `webconsole.evaluateJSAsync` (`resultID`).
- `evaluation-result.json`: `evaluationResult` notification.
- `source-long-string.json`: hand-made fixture for `longString` grip.
- `resources-websocket.json`: `resources-available-array` carrying `websocket` resources
  (`webSocketOpened`, `frameSent` [text, binary, close], `frameReceived` [text, binary], `webSocketClosed`).
  Captured against a local WebSocket echo server on 127.0.0.1:8808.
- `resources-error-message.json`: `resources-available-array` carrying `error-message` resources
  (`ReferenceError` script error with stacktrace and `cookieSameSite` warning).
  Captured from page scripts and cookies on http://127.0.0.1:8809/.
- `resources-css-message.json`: `resources-available-array` carrying `css-message` resources
  (CSS Parser warnings: unknown property and invalid value).
  Captured from stylesheet parsing on http://127.0.0.1:8809/.

Captured in the 0.1.3 probe (PROMPT-02, Firefox 157.0.1, visible window), the same session as
`bidi/get-tree-two-tabs.json`:
- `listTabs-two-tabs.json`: `listTabs` with the same three tabs (`browserId` 2/11/12,
  `browsingContextID` 3/12/13).
- `get-process.json`: reply from `root` to `getProcess { id: 0 }` (the parent process descriptor).
- `parent-process-target.json`: reply from the process descriptor to `getTarget` (its `consoleActor`).
- `browser-id-lookup.json`: `evaluationResult` of the `NavigableManager` lookup of the third tab
  (`result: 12`).
- `browser-id-lookup-null.json`: the same lookup for an unknown context (`result: {type: "null"}`).
- `breakpoint-positions-inline-none.json` / `breakpoint-positions-inline-second.json`: replies to
  `getBreakpointPositionsCompressed` for line 9 of a page with two inline `<script>` blocks, from the
  first source (`{}`) and the second (`{"9": [2]}`).
- `forwarding-cancelled.json`: `forwardingCancelled` notification from `root` after a debugger
  detached and its tab closed.

Captured in the 0.1.5 probe (Firefox 159.0, headless, `--start-debugger-server ws:6100`) on a page of
`127.0.0.1` whose iframe is of another origin (`localhost`, same port), which Firefox runs in its own
process. Its script `inner.js` paused at a breakpoint set through the watcher's breakpoint list:
- `frame-target-available.json`: `target-available-form` of the iframe's target
  (`isTopLevelTarget: false`, its own `threadActor` and `consoleActor`, `browsingContextID`, `url`).
- `frame-target-destroyed.json`: `target-destroyed-form` of the iframe's initial `about:blank` target,
  replaced once the iframe loaded its page.
- `frame-resources-sources.json`: `resources-available-array` carrying the iframe's `inner.js` source,
  from the iframe's target.
- `frame-resources-thread-state-paused.json`: `resources-available-array` carrying the iframe thread's
  `paused` state (`why: breakpoint`), from the iframe's target.

Captured in the service worker probe (issue #1, Firefox 160.0.1, visible window, `tests/firefox.sh`) on a
page of `127.0.0.1` that registers `/sw/sw.js`, the tab's watcher asked to `watchTargets` with
`targetType: "service_worker"` and the preference `dom.worker.console.dispatch_events_to_main_thread`
set to `false`:
- `sw-target-available.json`: `target-available-form` of the service worker (`targetType: "service_worker"`,
  `type: 2`, its `threadActor`, `consoleActor`, `id` and script `url`; no `isTopLevelTarget`).
- `sw-target-destroyed.json`: `target-destroyed-form` of the same worker (the whole form, `options: {}`).
- `sw-resources-sources.json`: `resources-available-array` carrying the worker's `sw.js` source, from
  the worker's target.
- `sw-resources-console-message.json`: `resources-available-array` carrying two `console-message`
  resources of the worker (`console.warn` and `console.error`, the latter with its `stacktrace`), from
  the worker's target. Firefox sent no `error-message` for the worker's uncaught errors, so none was
  captured.

Captured in the dedicated worker probe (issue #2, Firefox 160.0.1, visible window, `tests/firefox.sh`) on
a page of `127.0.0.1` that starts `/dw/worker.js` with `new Worker()`, the tab's watcher asked to
`watchTargets` with `targetType: "worker"` and `dom.worker.console.dispatch_events_to_main_thread` set to
`false`:
- `worker-target-available.json`: `target-available-form` of the page's dedicated worker
  (`targetType: "worker"`, `type: 0`, its `threadActor`, `consoleActor`, `id`, script `url` and the
  `relatedDocumentInnerWindowId` of the page).
- `worker-target-destroyed.json`: `target-destroyed-form` of the same worker (the tab closed).
- `worker-resources-sources.json`: `resources-available-array` carrying the worker's `worker.js` source,
  from the worker's target.
- `worker-resources-console-message.json`: `resources-available-array` carrying two `console-message`
  resources of the worker (`console.warn` with an object argument as a grip, and `console.error` with
  its `stacktrace`), from the worker's target.

In the `sw-*` and `worker-*` forms, `from` is the watcher (`watcher185`, `watcher59`) while the target
actors start with another actor's prefix (`watcher184.process26//`, `watcher58.process8//`): the prefix
is the content-process connection the watcher forwards through, as Firefox sent it, not an edit.

Captured in the evaluation probe (issue #3, Firefox 161.0, visible window, `tests/firefox.sh`) on a page of
`127.0.0.1`, from the tab's console actor, not paused:
- `evaluation-result-long-string.json`: `evaluationResult` of `evaluateJSAsync {text: "JSON.stringify(_self)",
  selectedObjectActor}` on the grip of an object holding a string of 30 000 characters: the answer is a
  `longString` grip (`actor`, `length` 30 014, its first 1 000 characters as `initial`).
- `evaluation-result-no-self.json`: `evaluationResult` of the same evaluation with a `selectedObjectActor`
  the console does not hold: `_self` is not bound, so the text throws a `ReferenceError` (`exception`,
  `exceptionMessage`, `hasException: true`, `result: {type: "undefined"}`).
