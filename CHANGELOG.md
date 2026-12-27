# Changelog

All notable changes to `bidi-lite` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.10] - 2026-12-27

### Fixed
- A reply that cannot be parsed no longer blocks its RDP actor. It was dropped,
  so the actor's request timed out and every later one to it did too, never sent,
  for the rest of the connection. The request now fails at once, and the next one
  goes out (#4).
- A BiDi command whose reply cannot be parsed fails at once, with the reason,
  instead of at its timeout (#4).
- A message nested 128 levels of JSON deep or more, which serde_json refuses by
  default, is read up to 320 levels, on BiDi and RDP connections alike. The
  `script.evaluate` or the `console.log` of an array 63 levels deep was enough to
  lose the reply or the event, and so was `Debugger::frame_environment` in a frame
  inside some 60 nested functions. Firefox sends up to some 2 000 levels: an
  event past the 320 is still lost (#4).
- A `session.new` whose reply cannot be parsed is followed by `session.end`, as
  one that times out: the session nobody held made Firefox refuse any other.

### Added
- `BidiError::UnreadableReply { method, source }`, the error of such a command or
  request, which was `BidiError::Timeout`. Firefox has run it by then.

## [0.1.9] - 2026-12-04

### Fixed
- A message holding a lone UTF-16 surrogate escape (`\ud800`: a page's string
  with half of a pair, returned, thrown or logged) is read with U+FFFD in its
  place, on BiDi and RDP connections alike. serde_json refuses such an escape,
  so the message was dropped: its command waited for the 10 s timeout and an
  event (a console message) was lost (browser-control-mcp#262).

## [0.1.8] - 2026-12-01

### Added
- Evaluate on the object of a grip, and read a string grip whole (#3):
  `TargetThread::evaluate_on_object` (`evaluateJSAsync` with
  `selectedObjectActor`, the object bound as `_self`: `JSON.stringify(_self)`
  reads an object a grip only previews), `TargetThread::evaluate_with` (now
  public: `evaluateJSAsync` with any parameters, sent as given, such as
  `frameActor` and `selectedObjectActor` together) and `RdpClient::text_of` (a
  string as is, a `longString` grip fetched whole with `substring`; `None` for
  a grip that holds no string).
- The README documents, as measured on Firefox 161, which grips
  `selectedObjectActor` accepts (only those the target's console gave; any
  other actor leaves `_self` unbound: a `ReferenceError`), how long they live
  (past `resume`, until the target navigates; a frame actor only until
  `resume`), and when a string becomes a `longString` (10 000 UTF-16 code
  units).

### Changed
- `Debugger::source_text` reads a `longString` through `RdpClient::text_of`,
  and now requires the grip's `type: "longString"`, which Firefox always sends.

## [0.1.7] - 2026-11-26

### Added
- The `Debugger` follows the tab's dedicated workers once asked (#2), the way it
  follows its service workers: `Debugger::watch_workers` (`watchTargets` with
  `targetType: "worker"`), `Debugger::unwatch_workers`,
  `Debugger::worker_targets`, `Debugger::worker_sources` and
  `Debugger::on_worker_resource` (resource packets of the tab's dedicated
  workers only). The workers of the tab's frames of another origin and nested
  workers are followed too. `WorkerTarget::is_dedicated_worker`.
- The README documents, as measured on Firefox 160, what a dedicated worker's
  target reports (its console with the preference
  `dom.worker.console.dispatch_events_to_main_thread` set to `false`, the
  messages replayed when it is announced, its uncaught errors staying on the
  page's `error-message`), and the other routes tried for a service worker's
  uncaught errors and own requests (its descriptor has no watcher; the parent
  process's watcher reports its requests, not its errors).

### Changed
- `Debugger::on_any_resource`, `on_any_thread_state`, `thread_of` and the
  column resolution of `set_breakpoint` / `breakable_column` include the tab's
  dedicated workers while they are watched; `Debugger::detach` unwatches them.
  Nothing changes unless `watch_workers` is called.

## [0.1.6] - 2026-11-25

### Added
- The `Debugger` follows the tab's service workers once asked (#1):
  `Debugger::watch_service_workers` (`watchTargets` with
  `targetType: "service_worker"`), `Debugger::unwatch_service_workers`,
  `Debugger::service_worker_targets`, `Debugger::service_worker_sources` and
  `Debugger::on_service_worker_resource` (resource packets of the tab's service
  workers only). `WorkerTarget` reads a worker's `target-available-form` /
  `target-destroyed-form`. A worker stopped by Firefox is forgotten, and
  followed again when it restarts under a new actor.
- The README documents the preference service workers' console messages need
  (`dom.worker.console.dispatch_events_to_main_thread`, `false`), its effect on
  dedicated workers, and what the tab's watcher does not report of a service
  worker (uncaught errors, its own requests), as measured on Firefox 160.

### Changed
- `Debugger::on_any_resource`, `on_any_thread_state`, `thread_of` and the
  column resolution of `set_breakpoint` / `breakable_column` include the tab's
  service workers while they are watched. Nothing changes unless
  `watch_service_workers` is called.
- `Debugger::detach` also unwatches the service workers when they are watched.

### Fixed
- `Debugger::breakable_column`, and so a column-less `set_breakpoint`, failed
  as a whole when one source with the URL was gone (`noSuchActor`: its frame
  navigated, or now its worker stopped). Such a source is skipped; if none is
  left, the URL counts as not loaded.
- A frame target that had ended could be followed again when a filter that
  lagged behind replayed its old `target-available-form`. Ended targets (and
  forgotten service workers) are remembered and their old forms ignored.

## [0.1.5] - 2026-11-01

### Added
- Iframes of another origin, which Firefox runs in their own process with their
  own target, thread, console and sources, are followed by the `Debugger`:
  `FrameTarget` (from `target-available-form` with `isTopLevelTarget: false`,
  forgotten on `target-destroyed-form`), `Debugger::frame_targets`,
  `Debugger::frame_sources`, `Debugger::on_any_resource` and
  `Debugger::on_any_thread_state` (the tab's and its frames' thread states).
- `TargetThread` (new module `rdp::thread`): pause, resume, steps, stack frames
  and evaluations on one target's thread and console.
  `Debugger::thread` (the current target's) and `Debugger::thread_of` (any
  target of the tab, frames included).

### Changed
- `Debugger::breakable_column`, and so a column-less `set_breakpoint`, also look
  in the sources of the tab's frames of another origin: the watcher's breakpoint
  list already covered them, but a breakpoint on a frame's script failed as not
  loaded. `set_breakpoint_resolved` says `resolved` for them too.
- `Debugger::pause`, `resume`, `step_*`, `frames`, `evaluate_on_frame` and
  `evaluate` go through `Debugger::thread()` (same requests).

## [0.1.4] - 2026-10-25

### Added
- `client::MAX_MESSAGE_SIZE` (256 MiB), the largest message a connection
  accepts.

### Fixed
- A message over 16 MiB (a huge `script.evaluate` result, a big page or source)
  closed the connection: tungstenite's default frame limit is 16 MiB and Firefox
  sends each message in one frame, so the reply never arrived and every later
  command failed with `Disconnected`. BiDi and RDP connections now accept
  messages and frames up to 256 MiB.

## [0.1.3] - 2026-10-14

### Added
- `Debugger::set_breakpoint_resolved`: sets a breakpoint like `set_breakpoint`
  and returns a `BoundBreakpoint` with the location sent (the column Firefox
  binds to) and whether a loaded source has the URL (`resolved`).
- `Debugger::breakable_column` and `Breakable`: the first breakable column of a
  line among the loaded sources with a URL, or why there is none.
- `RdpClient::tab_for_context` and `RdpClient::browser_id_of_context` (new module
  `rdp::context`): the RDP tab descriptor of a BiDi browsing context, matched by
  `browserId` through the Remote Agent's `NavigableManager` in the parent
  process. Tabs on the same URL are told apart and no tab is activated. `None`
  when no tab shows the context.
- `Debugger::attach_to_context`: attaches to the tab of a BiDi context; fails
  with `no such frame` when no tab shows it.
- `TabDescriptor::browsing_context_id` (`browsingContextID` of `listTabs`).

### Fixed
- `Debugger::set_breakpoint` without a column asked only the first loaded source
  with the URL. A page has one source per inline `<script>`, all with the page's
  URL, so a line of a later script failed with "has no breakable position". Every
  source with the URL is now asked.
- `RdpClient`: the `forwardingCancelled` notification root sends when a debugger
  detaches or its tab closes was taken as the reply to the next request to `root`
  (a `listTabs` or `getProcess` could receive the wrong packet). It is now
  recognised as a notification (`UNSOLICITED_TYPES`).

## [0.1.2] - 2026-10-12

### Added
- `Debugger::watch_resources`: watch any RDP watcher resource (such as `websocket`,
  `error-message`, `css-message`) with deduplication; types are remembered in
  shared state across clones.
- `Debugger::unwatch_resources`: stop watching specific extra resources with a
  one-way RDP request without disturbing the debugger's built-in types.
- `Debugger::watched_resources`: inspect all currently watched resource types.
- `Debugger::on_resource`: public stream filter for any resource type from the
  current top-level target, automatically following target switches.
- `parse_resources`: support reading entries from `resources-available-array`,
  `resources-updated-array`, and `resources-destroyed-array`.
- `Debugger::detach`: now unwatches all watched resources (both built-in and extra
  types) via one-way `unwatchResources` before `unwatchTargets`.
- Fixtures for `websocket`, `error-message`, and `css-message` captured from real
  Firefox 157 (`tests/fixtures/rdp/` and `tests/fixtures/SOURCES.md`).
- CI: pushing a version tag creates its GitHub release, with that version's
  CHANGELOG section as notes, once every check passes on the tag's code.

## [0.1.1] - 2026-10-11

### Changed
- README: the architecture overview now shows the three layers (your
  application, bidi-lite, Firefox) and what travels between them; `proxy_usage`
  is flagged as untested against a real proxy.

## [0.1.0] - 2026-10-11

### Added
- Project scaffolding: quality gates (`make check`: fmt, clippy, tests, docs,
  duplication), CI on Linux, macOS and Windows, `AGENTS.md`.
- `protocol` module: `WsCommand`, `WsResponse` (with `is_event`, `is_error` and
  `event_context`) and `NoParams`, the wire types of WebDriver BiDi. `NoParams`
  serializes to `{}` because BiDi rejects `"params": null`.
- `error` module: `BidiError` (`#[non_exhaustive]`), `BidiResult` and the
  `error::codes` constants. BiDi error codes are strings, so
  `ProtocolError { error, message, stacktrace }` replaces cdp-lite's numeric
  `code`. `BidiError::from_response` builds it from an error reply.
- `event_filter::EventFilter<T>`: a `Stream` over the shared event ring that
  keeps the messages a subscriber asked for: by module (`EventFilter::new`), by
  module and browsing context (`for_context`) or with any predicate
  (`with_predicate`). A subscriber that falls behind gets
  `BidiError::Lagged { skipped }` and keeps working with what it did not miss.
- `client::BidiClient`: opens the WebSocket (`connect`, `connect_with_capacity`)
  and sends any command with any `Serialize` params through `send_raw_command`,
  returning the raw reply. Replies are matched to commands by id, so they may
  arrive in any order; a BiDi error reply becomes `BidiError::ProtocolError`, an
  unanswered command `BidiError::Timeout` and a lost connection
  `BidiError::Disconnected`. Events are exposed through `subscribe`, `on_module`
  and `on_module_for_context`; a frame that is not valid JSON is logged and
  dropped without closing the connection. Also `session_url` and
  `EVENT_CHANNEL_CAPACITY`. The socket is closed when the last clone of the
  client is dropped. That does not end the session: Firefox keeps it until
  `end_session` is called and refuses a new one meanwhile, which is documented
  on `BidiClient`.
- Session layer on `BidiClient`: `new` and `new_with_capabilities` connect and
  start a session in one call, `start_session`, `end_session`, `status`,
  `session` and `session_id` manage it, and `subscribe_events` /
  `unsubscribe_events` turn on the events that `on_module` filters. Firefox
  allows a single session, so a busy browser is reported as
  `BidiError::SessionNotCreated` carrying the browser's own explanation, and a
  connection whose session could not start is closed. `SessionInfo`,
  `SessionStatus` and `default_capabilities` (Puppeteer's capabilities) are
  exported from `client`. The session is shared by every clone of the client.
- `browser::BrowserClient`: browser-level control over one session.
  `connect` (or `from_client` for a client built with custom capabilities),
  `list_contexts`, `list_tabs`, `attach`, `attach_to_all_tabs`, `new_tab`,
  `close_tab`, `set_discover_contexts`, `end` and `close_browser`. `attach`
  asks the browser first, so an unknown context fails with `no such frame`
  instead of on the first command; `new_tab` closes the tab it just opened if
  navigating it fails, so no orphan tab is left behind; `close_browser` counts a
  dropped socket as success because Firefox may close it before answering.
  Also `ContextInfo` (tolerant of the fields a browser leaves out) and
  `ReadinessState`.
- `tab::Tab`: the handle `BrowserClient` hands out for one top-level browsing
  context. `send_raw_command` sends exactly what it is given, because BiDi puts
  the context in a different place per command; the helpers `navigate`,
  `reload`, `activate`, `close`, `subscribe_events` / `unsubscribe_events` and
  `script_target` put it where each command expects it. `on_module` and
  `events` are filters limited to the tab (they need `subscribe_events` first).
  Also re-exports `ReadinessState`.
- `rdp` module, the Firefox Remote Debugging Protocol (the part of the debugger
  that BiDi lacks): `RdpPacket`, `encode_request` and `UNSOLICITED_TYPES` for the
  wire, and `RdpClient` (`connect`, `request`, `list_tabs`, `subscribe`, `on_type`,
  `on_actor`). RDP has no request ids, so each actor answers its requests in order:
  `RdpClient` keeps one request per actor on the wire and queues the rest, while
  requests to different actors run in parallel. A request that times out or is
  cancelled keeps its place until Firefox answers it, so a late reply is never
  handed to the next request. An RDP error surfaces as the same
  `BidiError::ProtocolError` as a BiDi one (`BidiError::from_rdp`), and
  `EventFilter` gains `rdp_type` and `rdp_actor` for the notifications.
  `RdpClient::send_oneway` sends the requests Firefox never answers (the
  watcher's `unwatchTargets` and `unwatchResources`).
- `rdp::debugger::Debugger`, JavaScript debugging over RDP: `attach`,
  `attach_by_url`, `attach_selected`; sources (`sources`, `source_text`,
  `find_in_sources`, `on_sources`); `set_breakpoint` / `remove_breakpoint`
  (optionally conditional); `set_pause_on_exceptions`; `pause`, `resume`,
  `step_over`, `step_into`, `step_out`; `on_thread_state`; `frames`,
  `frame_environment`, `evaluate_on_frame` and `evaluate`; `detach`. Breakpoints
  go through the watcher's breakpoint list, so they survive reloads and
  navigations; without a column the first breakable position of the line is
  used, and `find_in_sources` returns a line without a column for that reason:
  Firefox ignores a breakpoint at a column it cannot break at. Every
  navigation, reload included, gives the tab a new thread and
  console actor, which the debugger follows. `detach` removes the breakpoints
  it set before unwatching, because a breakpoint left behind freezes the page.
  Types and pure parsers (`SourceInfo`, `BreakpointLocation`, `FrameInfo`,
  `ThreadState`, `Evaluation`, `PauseOnExceptions`, `parse_thread_states`,
  `parse_sources`, `locate`...) live in `rdp::resources` and are re-exported
  from `rdp::debugger`. Checked against Firefox 157.
- Examples, each runnable against a real Firefox (`tests/firefox.sh start`):
  `simple` (start a session, navigate, end it); `filter_domains` (subscribe to
  events, then filter them by module); `runtime_usage` (`script.evaluate`,
  promises, `script.callFunction`, exceptions versus protocol errors, console);
  `multi_tab` (several tabs on one session, per-tab listeners, context discovery);
  `multi_tab_parallel` (several pages loading at once over one connection);
  `breakpoints_usage` (BiDi drives the page, the RDP debugger breaks in its
  script, reads a variable in the paused frame and pauses on an exception);
  `proxy_usage` (a per-user-context proxy with credentials answered from
  `network.authRequired`; skipped unless `PROXY_*` are set).
- `make e2e` (`tests/run_all_e2e.sh`): runs every example against a real
  Firefox and checks its output; not part of `make check`.
- Crate documentation with compiled examples: navigation, events, several tabs,
  raw access and JavaScript debugging.
- README: quick start, sessions, event subscription and lag, multiple tabs, a
  cdp-lite equivalence table, four architecture diagrams, the RDP debugger with
  its limitations, quality gates and examples.
- Ending things safely: `BidiClient::end_session` and
  `BrowserClient::close_browser` return `Disconnected` if the connection was
  already gone (nothing was sent, so the session is still reported); a
  `session.new` that times out is followed by `session.end`, so a session
  Firefox created anyway does not block it; `BrowserClient::end` resets context
  discovery so it can be turned on again in a new session.
- Logs never contain what a command or a message carries, so credentials and
  page data stay out of them at every level: commands are logged as id and
  method (RDP: type and actor), messages that cannot be routed by type and size.
- A command whose caller is cancelled (an outer timeout, `select!`, an aborted
  task) does not leave its id waiting for a reply.
- Requires Rust 1.98.
