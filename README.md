# bidi-lite

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust](https://img.shields.io/badge/rust-stable-brightgreen.svg)](https://www.rust-lang.org)

**bidi-lite** is a lightweight, asynchronous, and low-overhead Rust client for
**WebDriver BiDi**, focused on Firefox.

It is the sibling of [`cdp-lite`](https://github.com/raultov/cdp-lite) and keeps
its design: a minimal, wire-level interface over WebSockets for developers who
need raw control. Because WebDriver BiDi has no debugger, it also ships a
minimal client for the **Firefox Remote Debugging Protocol (RDP)**, so
JavaScript can still be paused, inspected and stepped.

Validated against **Firefox 157.0.1**.

---

## Features

* **Zero Bloat:** minimal dependencies and no unnecessary abstractions.
* **Fully Asynchronous:** built on top of `tokio` and `tungstenite`.
* **Low Overhead:** command/event dispatching with `oneshot` and `broadcast` channels.
* **Direct Protocol Access:** send any BiDi command (or RDP request) and receive raw JSON.
* **Event Filtering:** by module (`browsingContext`, `network`, `log`...) and by browsing context (tab).
* **Multi-Tab Control:** drive many tabs of one session over a single WebSocket.
* **JavaScript Debugging:** breakpoints, pausing, stepping, frames and evaluation over RDP.

---

## Quick Start

Add this to your `Cargo.toml`:

```toml
[dependencies]
bidi-lite = "0.1"
tokio = { version = "1", features = ["full"] }
```

Start Firefox with BiDi on port 9222, using a dedicated profile:

```bash
firefox --no-remote --profile "$HOME/bidi-lite-profile" --remote-debugging-port=9222
```

With **snap** Firefox (Ubuntu) the profile must live under `$HOME` and not in a
hidden directory or `/tmp`: the snap's AppArmor profile blocks them. In this
repository, `tests/firefox.sh start` does all of this (both ports included).

Then:

```rust
use bidi_lite::browser::BrowserClient;
use bidi_lite::error::BidiResult;
use bidi_lite::tab::ReadinessState;
use std::time::Duration;

#[tokio::main]
async fn main() -> BidiResult<()> {
    let browser = BrowserClient::connect("127.0.0.1:9222", Duration::from_secs(10)).await?;
    if let Some(tab) = browser.attach_to_all_tabs().await?.into_iter().next() {
        let reply = tab.navigate("https://www.rust-lang.org", ReadinessState::Complete).await?;
        println!("Firefox replied: {reply:?}");
    }
    // Always end the session: see "Sessions" below.
    browser.end().await?;
    Ok(())
}
```

---

## Sessions

* `BidiClient::new` (and `BrowserClient::connect`) connects to `ws://host/session`,
  checks `session.status` and creates a session with `session.new`, using
  Puppeteer's capabilities (`client::default_capabilities()`).
  `BidiClient::new_with_capabilities` sends your own.
* `BidiClient::connect` only opens the WebSocket: no session, so the browser
  accepts nothing but `session.status` and `session.new` until `start_session`.
* **Firefox allows a single session.** A second one fails with
  `BidiError::SessionNotCreated("Session already started")`.
* **The session outlives the connection.** Dropping the client closes the socket
  but does *not* end the session: Firefox keeps refusing new ones until the
  browser restarts, and a new connection cannot end it. Always call
  `BrowserClient::end()` (or `BidiClient::end_session()`); `close_browser()`
  closes Firefox altogether.

---

## Event Subscription

Two steps, and both are needed:

```rust
tab.subscribe_events(&["browsingContext.load", "log.entryAdded"]).await?; // tells Firefox
let mut events = tab.on_module("browsingContext");                         // filters locally
```

`subscribe_events` (`session.subscribe`) is what makes Firefox send events; it
is BiDi's equivalent of CDP's `Page.enable`. `on_module` only filters the
connection's event stream: without the subscription it stays silent forever.

* `client.on_module("network")` sees the events of every tab;
  `tab.on_module(..)` and `tab.events()` only those of that browsing context.
* The context is matched exactly (`params.context`, or `params.source.context`
  for `log.entryAdded`). **Iframes** are browsing contexts of their own, so their
  events do not reach the filter of the tab that contains them.

### Large messages

A connection (BiDi or RDP) accepts WebSocket messages up to
`client::MAX_MESSAGE_SIZE` (256 MiB, as `cdp-lite`). Firefox sends each message
in one frame, and the WebSocket library's default 16 MiB frame limit used to
close the connection on a larger reply (a huge `script.evaluate` result, a big
page or source).

### Deeply nested messages

serde_json refuses JSON nested 128 levels deep or more by default, and Firefox
sends deeper messages: BiDi takes two levels per level of a value, so an array
63 levels deep was enough to lose the reply to `script.evaluate` (or the
`log.entryAdded` of a `console.log`), and so was `Debugger::frame_environment` in
a frame inside some 60 nested functions. A connection (BiDi or RDP) reads
messages up to 320 levels deep, as `cdp-lite`. Firefox 162 goes on to some 2 000:
past the 320 a command fails with `BidiError::UnreadableReply` (see below), and
an event is **lost** (logged, no error).

### Lone surrogates and unparsable messages

A page can hold a string with half of a UTF-16 surrogate pair (`'a\ud800'`),
which Firefox writes in its JSON as the escape `\ud800`. Rust strings cannot
hold it and serde_json refuses it, so such a message used to be dropped: its
command waited for the timeout, and an event was lost. Before routing, every
message (BiDi and RDP) has each lone surrogate escape replaced by `\ufffd`
(U+FFFD), as `String.prototype.toWellFormed` does in the page; a surrogate
pair is kept.

A message that still cannot be parsed is logged (its size, never its content)
and never closes the connection. If it answers a command or an RDP request, that
one fails at once with `BidiError::UnreadableReply`, which gives the reason, and
the next request queued for that RDP actor goes out. Firefox has run it by then:
sending it again repeats its effects.

### Event loss and `BidiError::Lagged`

One connection carries the events of every module of every tab through a single
ring (`client::EVENT_CHANNEL_CAPACITY`, 4096 by default; raise it with
`connect_with_capacity` when driving many tabs). If a listener falls behind, the
events it could not read are **dropped** and the stream yields:

```rust
BidiError::Lagged { skipped: 6 }
```

The listener then keeps working and receives everything it did not miss. Nothing
is discarded silently: `skipped` is exactly how many events went missing. If
your listener caches event-derived state, treat `Lagged` as "that cache is now
incomplete" and ask for the state again, for example with
`browsingContext.getTree` or `script.getRealms`.

---

## Multiple Tabs

Every tab shares one connection and one session. Command ids are allocated per
connection, so replies of many tabs can interleave without being mixed up.

| `BrowserClient` | What it does |
| --- | --- |
| `list_tabs()` / `list_contexts()` | Top-level contexts / the whole tree (`browsingContext.getTree`) |
| `attach(context)` | A `Tab` for an existing context (checked with the browser first) |
| `attach_to_all_tabs()` | A `Tab` for every top-level context, in one round trip |
| `new_tab(url)` | Opens a tab and navigates it without waiting; closes it again if navigation fails |
| `close_tab(context)` | `browsingContext.close` |
| `set_discover_contexts(bool)` | Turns `contextCreated` / `contextDestroyed` on or off |
| `end()` / `close_browser()` | Ends the session / closes Firefox |

| `Tab` | What it does |
| --- | --- |
| `send_raw_command(method, params)` | Any command, **verbatim**: put the context where the command expects it |
| `navigate(url, wait)` / `reload(wait)` | `wait` is a `ReadinessState`: `None`, `Interactive` or `Complete` |
| `activate()` / `close()` | Bring to front / close |
| `subscribe_events(events)` / `unsubscribe_events(ids)` | Subscriptions scoped to this tab |
| `on_module(module)` / `events()` | This tab's events, by module or all of them |
| `script_target()` | `{"context": id}`, the `target` of `script.evaluate` / `script.callFunction` |

Firefox refuses top-level navigation to `data:` URLs (`unsupported operation`);
use `http(s):`, `file:` or `about:blank`.

---

## Coming from cdp-lite

| cdp-lite | bidi-lite |
| --- | --- |
| `CdpClient::new(host, t)` | `BidiClient::new(host, t)` (+ `session.new`) |
| `CdpClient::connect(ws, t)` | `BidiClient::connect(ws, t)` (no session) |
| `on_domain("Page")` | `on_module("browsingContext")` (+ `subscribe_events`) |
| `Page.enable` | `session.subscribe` |
| `Tab::session_id()` | `Tab::context_id()` |
| `Tab::send_raw_command` (injects `sessionId`) | `Tab::send_raw_command` (verbatim) + helpers |
| `Tab::detach()` | `Tab::unsubscribe_events(..)` |
| `set_discover_targets` | `set_discover_contexts` |
| `TargetInfo` | `ContextInfo` |
| `CdpError::ProtocolError{code: i64}` | `BidiError::ProtocolError{error: String}` |
| `CdpError::UnreadableReply` | `BidiError::UnreadableReply` |
| `Runtime.evaluate` | `script.evaluate` + `tab.script_target()` |
| `Debugger.enable` | `RdpClient::connect` + `Debugger::attach*` |
| `Debugger.setBreakpointByUrl` | `Debugger::set_breakpoint` |
| `Debugger.paused` | `Debugger::on_thread_state` + `parse_thread_states` |
| `Debugger.evaluateOnCallFrame` | `Debugger::evaluate_on_frame` |
| `Runtime.callFunctionOn` (an object of a pause) | `TargetThread::evaluate_on_object` (`_self`) + `RdpClient::text_of` |
| `Debugger.resume` / `stepOver` / `stepInto` / `stepOut` | `resume` / `step_over` / `step_into` / `step_out` |
| `Debugger.setPauseOnExceptions` | `set_pause_on_exceptions` |

---

## Architecture

**User, library, browser.** Your code calls typed Rust methods; bidi-lite turns
them into JSON over two WebSockets to the same Firefox, and turns the replies
and events that come back into `Result`s and `Stream`s.

```text
 ┌─────────────────────────── your application ────────────────────────────┐
 │  calls methods, awaits Results, reads event Streams                      │
 │  browser.new_tab(..)   tab.navigate(..)   tab.on_module(..)              │
 │  debugger.set_breakpoint(..)   debugger.on_thread_state()                │
 └──────────────┬───────────────────────────────────────▲──────────────────┘
                │ method calls                          │ Result<WsResponse | RdpPacket>
                ▼                                       │ EventFilter streams
 ┌─────────────────────────────── bidi-lite ───────────┴───────────────────┐
 │  BrowserClient ── Tab                     rdp::Debugger                  │
 │        │  (context placed per command)          │ (watcher, sources,     │
 │        ▼                                        ▼  breakpoints, frames)  │
 │  BidiClient                                RdpClient                     │
 │   ids ↔ replies, session,                   per-actor FIFO queues        │
 │   event ring + filters                      notification ring + filters  │
 │        │                                        │                        │
 │  transport: one WebSocket each; writer task + reader task (shared code)  │
 └────────┼────────────────────────────────────────┼───────────────────────┘
          │ ws://127.0.0.1:9222/session            │ ws://127.0.0.1:6000
          │ JSON commands ⇄ replies + events       │ JSON requests ⇄ replies + notifications
 ┌────────▼────────────────────────────────────────▼───────────────────────┐
 │ Firefox                                                                  │
 │  Remote Agent (WebDriver BiDi)          DevTools server (RDP)            │
 │  tabs, navigation, script,              sources, breakpoints, pause,     │
 │  network, logs                          frames, evaluation               │
 └──────────────────────────────────────────────────────────────────────────┘
```

Both clients are cheap to clone; every clone shares its connection. The two
connections are independent: BiDi works without the debugger port.

**A BiDi command, round trip.** The caller gets a fresh id and waits on a
`oneshot` channel; a writer task owns the socket's sink and a reader task routes
every reply to the waiting caller by id.

```text
 caller task                BidiClient                     background tasks              Firefox
 ───────────                ──────────                     ────────────────              ───────
 send_raw_command(m, p) ─► id = next_id++ (AtomicU64)
                           pending[id] = oneshot::Sender
                           {"id","method","params"} ──► mpsc ──► writer task ──► WS text ──►
                           await oneshot (timeout)                                           │
                                                                                             ▼
                                                           reader task ◄── WS text ◄── {"type":"success","id",..}
                                                           route_message: pending.remove(id)
 Ok(WsResponse) ◄───────── oneshot::Receiver ◄───────────── .send(response)
   or ProtocolError / Timeout (id removed) / Disconnected (socket closed → pending cleared)
```

**BiDi events.** Firefox only sends what the session subscribed to. The reader
task puts every event in one broadcast ring; each `EventFilter` is a subscriber's
view of it.

```text
 tab.subscribe_events(["browsingContext.load"])  ──► session.subscribe {events, contexts:[ctx]}
                                                      (without this, Firefox sends nothing)

 Firefox ── {"type":"event","method":"browsingContext.load","params":{"context":"T1",..}} ──►
   reader task ── route_message ──► broadcast ring (EVENT_CHANNEL_CAPACITY = 4096)
                                       ├──► EventFilter  on_module("browsingContext")       → every tab
                                       ├──► EventFilter  tab(T1).on_module("browsingContext") → T1 only
                                       └──► EventFilter  tab(T2).events()                    → (skipped)
   a slow subscriber that falls behind the ring gets Err(BidiError::Lagged { skipped })
```

**An RDP request.** RDP has no ids: each actor answers its requests in order. So
each actor has at most one request on the wire and the rest wait in a queue;
requests to different actors run in parallel.

```text
 request("thread1","resume",..) ─► actors["thread1"] busy? ─ no ─► send now ──► writer ──► Firefox
                                                         └ yes ─► queue (VecDeque)
 Firefox ── {"from":"thread1", ..no "type"..} ─► reader ─► route_packet:
                                    reply to thread1's active request; send its next queued one
 Firefox ── {"from":"watcher1","type":"resources-available-array",..} ─► broadcast ─► EventFilter<RdpPacket>
                                    (`type` in UNSOLICITED_TYPES ⇒ notification, never a reply)
```

| Where it lives | |
| --- | --- |
| `transport.rs` | WebSocket, writer task, reader loop (shared by both protocols) |
| `client.rs`, `session.rs` | ids, pending replies, routing; session and subscriptions |
| `rdp/client.rs` | per-actor request queues |
| `event_filter.rs` | module, context, type and actor filters; lag |

---

## Debugging JavaScript (RDP)

WebDriver BiDi has no breakpoints, pausing or stack frames. `rdp::debugger::Debugger`
drives the debugger Firefox's own DevTools use, over a second connection.

Firefox needs the DevTools server and three preferences in the profile's `user.js`:

```bash
firefox --no-remote --profile "$HOME/bidi-lite-profile" \
        --remote-debugging-port=9222 --start-debugger-server ws:6000
```

```js
user_pref("devtools.debugger.remote-enabled", true);
user_pref("devtools.chrome.enabled", true);
user_pref("devtools.debugger.prompt-connection", false);
```

Firefox refuses to start the DevTools server unless the first two are `true`.

> **Security:** with these preferences any local process can connect to the
> debugger port without being asked, with the debugger's full power over the
> browser. Use them only with a dedicated profile and with the server on
> `127.0.0.1`.

```rust
let rdp = RdpClient::connect("127.0.0.1:6000", Duration::from_secs(10)).await?;
// `tab` is the `Tab` driven over BiDi; it is not activated.
let debugger = Debugger::attach_to_context(&rdp, tab.context_id()).await?;
if let Some((_, location)) = debugger.find_in_sources("nav_dropdown.value").await? {
    debugger.set_breakpoint(&location, None).await?;
}
let mut states = debugger.on_thread_state();
// ... on ThreadState::Paused: frames(), evaluate_on_frame(), resume(), step_over() ...
debugger.detach().await?;
```

* Breakpoints go through the tab's breakpoint list, so they **survive reloads and
  navigations**. Firefox only breaks at exact breakable positions; without a
  column, `set_breakpoint` takes the first one of the line from the loaded
  sources with that URL. A page has one source per inline `<script>`, all with
  the page's URL: every one of them is asked.
* `set_breakpoint_resolved` does the same and returns a `BoundBreakpoint`: the
  location sent (column included) and `resolved`, `false` when no loaded script
  has the URL yet (the breakpoint then binds when it loads; this needs a column).
  `breakable_column(url, line)` answers `Breakable::NotLoaded`, `At(column)` or
  `Nowhere` without setting anything.
* Every navigation, reload included, gives the tab a new thread and console
  actor; the debugger follows them.
* One thread-state packet can carry several states (after a step: `resumed` and
  the new `paused`): read every state `parse_thread_states` returns.

### Reading a value whole

An evaluation answers with a *grip*, which only previews an object: its first
ten properties, a nested object as its class, a string as its first
characters. Run a function on the object itself, bound as `_self`, and read
its answer whole:

```rust
let thread = debugger.thread(); // or thread_of(..), for a frame or a worker
let grip = thread.evaluate_on_frame(&frame_actor, "order").await?;
if let Some(object) = grip.result["actor"].as_str() {
    let json = thread.evaluate_on_object(object, "JSON.stringify(_self)").await?;
    let text = rdp.text_of(&json.result).await?; // None if it is no string
}
```

* `evaluate_on_object(actor, text)` sends `evaluateJSAsync` with
  `selectedObjectActor`. `evaluate_with(params)` sends any parameters as given,
  e.g. `frameActor` and `selectedObjectActor` together, to also see the paused
  frame's variables.
* `RdpClient::text_of(grip)` returns a string as is, and fetches a `longString`
  grip whole (`substring` from 0 to its `length`). `Debugger::source_text` reads
  a big script the same way.
* Measured on Firefox 161:
  * **Which grips:** only those this target's console gave, i.e. the result of an
    evaluation, in a paused frame or not. Any other actor leaves `_self`
    unbound and the evaluation throws `ReferenceError: _self is not defined`
    (in `Evaluation::exception`; it is not an error of the request). That
    includes another target's grip (a frame of another origin, a worker), a
    grip of a frame's scopes (`frame_environment`) or of its `this`, and an
    unknown actor.
  * **How long a grip lives:** a console's grip, and its `longString`, outlive
    `resume` and later pauses; they die with the console, at the target's next
    navigation (`noSuchActor` on the old console, `_self` unbound on the new
    one). A frame actor lives until `resume`: an evaluation on it afterwards
    gets no result and ends in `BidiError::Timeout`.
  * **Long strings:** a string of 10 000 UTF-16 code units or more comes as a
    `longString` grip with its first 1 000 as `initial`, and its `length` in
    code units. 9 999 still comes whole.

### Iframes of another origin

Firefox runs an iframe of another origin in its own process, with its own
target, thread, console and sources; the tab's watcher announces it like the
top-level document. The debugger follows these frames as they come and go:

```rust
for frame in debugger.frame_targets() {
    // frame.actor, frame.thread_actor, frame.console_actor, frame.browsing_context_id, frame.url
    let scripts = debugger.frame_sources(&frame.actor);
}
let mut states = debugger.on_any_thread_state(); // the tab's and its frames' pauses
// A pause's packet comes from a target actor: act in that target's thread.
if let Some(thread) = debugger.thread_of(packet.from.as_deref().unwrap_or_default()) {
    thread.evaluate_on_frame(&frame_actor, "n").await?;
    thread.resume().await?;
}
```

* Breakpoints need nothing more: the watcher's breakpoint list covers the frames,
  and a column-less breakpoint takes its column from the frames' sources too.
* `sources()`, `on_thread_state()`, `on_resource()`, `resume()`, `frames()`... keep
  acting on the top-level document; `thread()` is its `TargetThread`.
* Same-origin iframes share their parent's target: their scripts are among its
  sources.

### Service workers

The tab's watcher also announces the tab's service workers, each a target with
its own thread, console and sources, once asked. It is opt-in:

```rust
debugger.watch_resources(&["console-message"]).await?;
let mut worker_console = debugger.on_service_worker_resource("console-message");
debugger.watch_service_workers().await?; // `detach()` unwatches them
for worker in debugger.service_worker_targets() {
    // worker.actor, worker.thread_actor, worker.console_actor, worker.id, worker.url
    let scripts = debugger.service_worker_sources(&worker.actor);
}
```

* `on_service_worker_resource(kind)` yields only the workers' packets;
  `on_any_resource(kind)` and `on_any_thread_state()` include them too (the
  packet's `from` is a `WorkerTarget::actor`), `on_resource(kind)` does not.
* Breakpoints bind in the workers' scripts through the tab's breakpoint list, a
  column-less one included; a worker's pause is resumed with
  `thread_of(&worker.actor)`.
* A worker comes and goes on its own: Firefox stops an idle one (after 30 s by
  default) and announces its end, then starts it again on its next event under
  a new target actor, with the same `id`. Its sources go with it: while it is
  stopped, a column-less breakpoint on its script fails as not loaded; give the
  column, and it binds when the worker starts. Firefox announces a worker
  shortly *after* answering `watchTargets`, so the list can be empty right
  after `watch_service_workers()` returns. `unwatch_service_workers()` stops
  and forgets them; watching again announces the running worker under a new
  actor.
* Each time Firefox announces a worker's target, that target first sends the
  console messages the worker logged before (Firefox keeps them): after a
  restart or a new `watch_service_workers()`, earlier messages come again.
* **Console messages need a preference.** By default Firefox hands the console
  calls of every worker to the main thread of the worker's process, and the
  worker's target reports none; a service worker runs in another process than
  its page, so its messages reach neither the tab nor BiDi's `log.entryAdded`.
  With this preference they come from the worker's target as `console-message`
  resources (`console.error` included, with its stack):

  ```js
  user_pref("dom.worker.console.dispatch_events_to_main_thread", false);
  ```

  It applies to **every** worker: the console calls of dedicated workers then
  no longer reach BiDi's `log.entryAdded` nor the page's `console-message`
  either (measured on Firefox 160). Follow the dedicated workers too (below)
  to read theirs from their own targets.
* **Not reported by the tab's watcher** (Firefox 160): a worker's uncaught
  errors (no `error-message` from any target; `console.error` calls do arrive)
  and the requests the worker itself makes (no `network-event`). The page's
  requests that the worker answers are the page's own `network-event`s, with
  `fromServiceWorker: true` in their updates. Other routes, measured: the
  worker's own descriptor (a content process target's `listWorkers`) has no
  `getWatcher`; the parent process's watcher (`root.getProcess {id: 0}`, then
  `getWatcher`, as the Browser Toolbox does) does report the worker's own
  requests as `network-event`s (`browsingContextID: -1`,
  `cause.loadingDocumentUri` the worker's script), among every other request
  of the browser, but not its uncaught errors either, even following process
  and service worker targets. Those errors reach no watcher: a Firefox limit.

### Dedicated workers

The workers a page starts with `new Worker()` are followed the same way, once
asked:

```rust
debugger.watch_resources(&["console-message"]).await?;
let mut worker_console = debugger.on_worker_resource("console-message");
debugger.watch_workers().await?; // `detach()` unwatches them
for worker in debugger.worker_targets() {
    let scripts = debugger.worker_sources(&worker.actor);
}
```

* Followed (Firefox 160): the workers of the page, those of its frames of
  another origin, and nested ones (started by a worker), each announced with
  `targetType: "worker"` shortly after `watchTargets` answers, or when it
  starts. One ends with a `target-destroyed-form` when it is terminated or its
  document goes (a navigation).
* `on_worker_resource(kind)` yields only their packets; `on_any_resource(kind)`
  and `on_any_thread_state()` include them; breakpoints bind in their scripts
  and `thread_of(&worker.actor)` resumes a pause. Service workers are kept
  apart: `worker_targets()` and `on_worker_resource` never include them.
* **Their console** comes from their own targets only with the preference
  above set to `false`: levels, arguments (objects as grips of the worker) and
  the stack of `console.error`. By default it comes from the page's (or the
  frame's) target, as BiDi's `log.entryAdded` does.
* Each announcement first replays the console messages the worker logged
  before; watching again announces the running workers under new actors and
  replays them again.
* Their uncaught errors stay on the page's target: an `error-message` with
  `category: "Web Worker"`, whatever the preference; their targets send none,
  so they are not reported twice. Their requests are the watcher's
  `network-event`s, as the page's are.

### Watching Extra RDP Resources (WebSocket frames, console, errors)

Firefox's watcher can track resources beyond sources and thread states, such as
`"websocket"`, `"error-message"`, `"css-message"`, and `"console-message"`.
Watched types persist across reloads and navigations; `on_resource` automatically
follows the current target:

```rust
debugger.watch_resources(&["websocket"]).await?;
let mut ws_stream = debugger.on_resource("websocket");

while let Some(packet) = ws_stream.next().await {
    let packet = packet?;
    for item in parse_resources(&packet, "websocket") {
        if let Some(msg_type) = item.get("wsMessageType").and_then(|t| t.as_str()) {
            if let Some(payload) = item.get("data").and_then(|d| d.get("payload")).and_then(|p| p.as_str()) {
                println!("{msg_type}: frame size = {} bytes", payload.len());
            }
        }
    }
}

// When done, extra resources can be unwatched individually or all at once via detach():
debugger.unwatch_resources(&["websocket"])?;
```

### Limitations

* **Two ports and two connections.** Without `--start-debugger-server`,
  `RdpClient::connect` fails with a WebSocket error.
* **RDP is not a standard.** It can change between Firefox versions; this crate
  is validated against Firefox 157, and `make e2e` re-checks it.
* **Finding the tab.** BiDi and RDP name tabs differently (a UUID, an actor) and
  share no id on the wire. `Debugger::attach_to_context` and
  `RdpClient::tab_for_context` ask Firefox's Remote Agent, in the parent process,
  for the `browserId` of the BiDi context and pick the descriptor with it: tabs
  on the same URL are told apart and no tab is activated. This needs
  `devtools.chrome.enabled` (already required above), works for top-level
  contexts only, and is validated on Firefox 157. `attach_selected` (the
  selected tab) and `attach_by_url` (the *first* tab whose URL matches) remain.
* **Iframes:** frames of another origin are followed (see above), validated on
  Firefox 159; `find_in_sources` searches the top-level document only.
* **Service workers** are followed once watched (see above), validated on
  Firefox 160. Their console messages need
  `dom.worker.console.dispatch_events_to_main_thread` set to `false`; their
  uncaught errors and their own requests do not reach the tab's watcher.
* **Dedicated workers** are followed once watched, validated on Firefox 160;
  their console comes from their own targets only with that same preference.
  Shared workers are not followed.
* **Requests to the same RDP actor are serialised**, and one that is never
  answered blocks its actor's queue until the connection is replaced.
* **A breakpoint outlives its debugger.** Unwatching does not remove
  breakpoints, so a `Debugger` dropped without `detach()` leaves them set, and
  hitting one freezes the page until the RDP connection closes. `detach()`
  removes them first. A paused thread stays paused until `resume()`.

### Logging

At `debug` level the transport logs every command it sends, payload included.
Do not enable it in production for commands that carry secrets (for example the
credentials of `network.continueWithAuth`).

---

## Quality gates

* `make check`: `cargo fmt --check`, `clippy --all-targets -D warnings`, unit
  tests and doctests (no browser: an in-process mock WebSocket server stands in
  for Firefox, fed with messages captured from it), `cargo doc -D warnings`, and
  the duplication check at 0. CI runs it on Linux, macOS and Windows.
* `make e2e`: runs every example against a real Firefox started by
  `tests/firefox.sh` (Linux/macOS, needs a display and network). Not a gate.
* `make check-all`: both.

---

## Advanced examples

Each one runs against a real Firefox (`tests/firefox.sh start`):

| Example | What it shows |
| --- | --- |
| `simple` | Start a session, navigate, end it |
| `filter_domains` | Subscribe to events and filter them by module |
| `runtime_usage` | `script.evaluate`, promises, `script.callFunction`, exceptions, console |
| `multi_tab` | Several tabs, per-tab listeners, context discovery |
| `multi_tab_parallel` | Several pages loading at once over one connection |
| `breakpoints_usage` | BiDi drives the page, the RDP debugger breaks in its script |
| `proxy_usage` | A per-user-context authenticated proxy (needs `PROXY_HOST`, `PROXY_PORT`, `PROXY_USER`, `PROXY_PASS`). **Not tested against a real proxy** (see below) |

```bash
cargo run --example breakpoints_usage
```

> **`proxy_usage` is untested with a real proxy.** It was only run against an
> unreachable proxy: Firefox accepted every command and routed the tab through
> the proxy (the navigation was refused by it), and the example cleaned up. The
> authentication step (`network.continueWithAuth` answering a 407) has never run
> against a proxy that asks for credentials.

---

## Why bidi-lite?

WebDriver BiDi is the standard, cross-browser successor of CDP, and Firefox's
way to be automated. `bidi-lite` gives you that protocol directly, with the same
small surface as `cdp-lite`, plus the one thing BiDi lacks: a debugger.
Higher-level libraries can build on both crates to drive Chromium and Firefox
alike.

## License

This project is licensed under the MIT License; see [LICENSE](LICENSE).

## Contributing

Contributions are welcome. Read [AGENTS.md](AGENTS.md) for the conventions
(TDD, no `unsafe`, no `#[allow]`, duplication at 0) and make sure `make check`
passes before opening a pull request.
