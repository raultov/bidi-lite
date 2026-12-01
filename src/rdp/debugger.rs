//! JavaScript debugging over RDP: breakpoints, pause, stack frames, and evaluation.
//!
//! WebDriver BiDi has no debugger, so [`Debugger`] drives the one Firefox's own
//! DevTools use, through an [`RdpClient`]. It follows the watcher-based
//! bootstrap of modern DevTools: one watcher per tab announces the tab's
//! top-level target (thread and console actors) and its sources, and keeps
//! announcing the new target every time the tab navigates, reloads included.
//! The same watcher announces the tab's iframes of another origin and, once
//! asked, its dedicated and service workers, each a target with its own
//! thread and sources.

use crate::client::EVENT_CHANNEL_CAPACITY;
use crate::error::{BidiError, BidiResult, codes};
use crate::event_filter::EventFilter;
use crate::protocol::{NoParams, str_at};
use crate::rdp::client::{RdpClient, TabDescriptor};
use crate::rdp::protocol::{RdpPacket, actor_in};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::task::AbortHandle;
use tokio::time::{Instant, timeout_at};

pub use crate::rdp::resources::{
    BoundBreakpoint, Breakable, BreakpointLocation, Evaluation, FrameInfo, FrameLocation,
    FrameTarget, PauseOnExceptions, SourceInfo, ThreadState, WorkerTarget, locate, parse_resources,
    parse_sources, parse_thread_states,
};
pub use crate::rdp::thread::TargetThread;

/// The resources the debugger watches.
const RESOURCE_TYPES: [&str; 2] = ["source", "thread-state"];

/// The actors of the tab's current top-level target.
#[derive(Debug, Clone)]
struct TargetForm {
    actor: String,
    thread_actor: String,
    console_actor: String,
}

/// The kinds of workers the debugger can follow, each opt-in, in the order
/// [`Debugger::detach`] unwatches them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerKind {
    /// `new Worker()`: [`Debugger::watch_workers`].
    Dedicated,
    /// [`Debugger::watch_service_workers`].
    Service,
}

impl WorkerKind {
    const ALL: [Self; 2] = [Self::Dedicated, Self::Service];

    /// The `targetType` of `watchTargets` and `unwatchTargets`.
    fn target_type(self) -> &'static str {
        match self {
            Self::Dedicated => "worker",
            Self::Service => "service_worker",
        }
    }

    fn of(worker: &WorkerTarget) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.target_type() == worker.target_type)
    }
}

/// A target of the tab other than its top-level document.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OtherTarget {
    /// An iframe of another origin.
    Frame(FrameTarget),
    /// A worker of a kind that is watched.
    Worker(WorkerTarget),
}

impl OtherTarget {
    /// The frame a form announces or ends, or the worker when its kind is
    /// among the `watched` ones.
    fn from_form(body: &Value, watched: &[WorkerKind]) -> Option<Self> {
        if let Some(frame) = FrameTarget::from_form(body) {
            return Some(Self::Frame(frame));
        }
        WorkerTarget::from_form(body)
            .filter(|worker| WorkerKind::of(worker).is_some_and(|kind| watched.contains(&kind)))
            .map(Self::Worker)
    }

    /// The worker, if it is one of `kind`.
    fn worker_of(&self, kind: WorkerKind) -> Option<&WorkerTarget> {
        self.worker()
            .filter(|worker| WorkerKind::of(worker) == Some(kind))
    }

    fn actor(&self) -> &str {
        match self {
            Self::Frame(frame) => &frame.actor,
            Self::Worker(worker) => &worker.actor,
        }
    }

    fn frame(&self) -> Option<&FrameTarget> {
        match self {
            Self::Frame(frame) => Some(frame),
            Self::Worker(_) => None,
        }
    }

    fn worker(&self) -> Option<&WorkerTarget> {
        match self {
            Self::Worker(worker) => Some(worker),
            Self::Frame(_) => None,
        }
    }

    fn thread(&self, client: &RdpClient) -> TargetThread {
        let (thread, console) = match self {
            Self::Frame(frame) => (&frame.thread_actor, &frame.console_actor),
            Self::Worker(worker) => (&worker.thread_actor, &worker.console_actor),
        };
        TargetThread::new(client, thread, console)
    }
}

/// A target of the tab other than its top-level document, and its sources.
struct OtherState {
    target: OtherTarget,
    sources: Vec<SourceInfo>,
}

/// What the background task keeps up to date, shared by every clone.
#[derive(Default)]
struct State {
    target: Option<TargetForm>,
    sources: Vec<SourceInfo>,
    /// The tab's other targets alive, in the order announced: its frames of
    /// another origin (see [`FrameTarget`]), and its workers of the kinds
    /// watched (see [`WorkerTarget`]).
    others: Vec<OtherState>,
    sources_complete: bool,
    /// The breakpoints set through this debugger, column resolved, so that
    /// `remove_breakpoint` and `detach` send the same location.
    breakpoints: Vec<BreakpointLocation>,
    extra_resources: Vec<String>,
    /// The kinds of workers watched, or being watched.
    workers: Vec<WorkerKind>,
    /// The other targets that ended or were forgotten, newest last. A filter
    /// that lags behind replays old forms when it is polled again; an old
    /// form of one of these must not bring it back. Firefox never reuses an
    /// actor on a connection (a worker watched again comes under a new one).
    ended: VecDeque<String>,
}

/// How many ended targets [`State`] remembers: as many as packets the default
/// event ring holds, the furthest a filter can lag before it reports `Lagged`.
const ENDED_TARGETS: usize = EVENT_CHANNEL_CAPACITY;

impl State {
    /// Forgets the other target `actor` for good.
    fn end(&mut self, actor: &str) {
        self.others.retain(|other| other.target.actor() != actor);
        if self.ended.iter().any(|ended| ended == actor) {
            return;
        }
        if self.ended.len() == ENDED_TARGETS {
            self.ended.pop_front();
        }
        self.ended.push_back(actor.to_string());
    }
}

type Shared = Arc<RwLock<State>>;

/// The background task, stopped when the last clone of the debugger is dropped.
///
/// Without it the task would live as long as the connection, one more for every
/// debugger attached and dropped on a long-lived `RdpClient`.
struct Follower(AbortHandle);

impl Drop for Follower {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// A panic while holding the lock cannot leave `State` half-written in a way that
// matters (each field is replaced whole), so a poisoned lock is still usable.
fn read(state: &Shared) -> RwLockReadGuard<'_, State> {
    state.read().unwrap_or_else(PoisonError::into_inner)
}

fn write(state: &Shared) -> RwLockWriteGuard<'_, State> {
    state.write().unwrap_or_else(PoisonError::into_inner)
}

/// The debugger of one tab.
///
/// Cloning is cheap; every clone shares the same state. Breakpoints are set
/// through the watcher's breakpoint list, so they survive reloads and
/// navigations. Call [`Debugger::detach`] when done: a breakpoint left behind
/// freezes the page the next time it is hit.
#[derive(Clone)]
pub struct Debugger {
    client: RdpClient,
    watcher: String,
    breakpoint_list: String,
    thread_configuration: String,
    state: Shared,
    follower: Arc<Follower>,
}

impl Debugger {
    /// Attaches to a tab: watcher bootstrap, first top-level target, sources.
    ///
    /// Fails with `Timeout { method: "watchTargets", .. }` if no top-level target
    /// is announced within the client's timeout.
    pub async fn attach(client: &RdpClient, tab: &TabDescriptor) -> BidiResult<Self> {
        // Subscribed first: the target and the sources are announced before the
        // replies of `watchTargets` and `watchResources`.
        let mut events = client.subscribe();
        let switching =
            json!({ "isServerTargetSwitchingEnabled": true, "isPopupDebuggingEnabled": false });
        let watcher = actor_in(
            client.request(&tab.actor, "getWatcher", switching).await?,
            &["actor"],
            "getWatcher",
        )?;
        let breakpoint_list = actor_in(
            client
                .request(&watcher, "getBreakpointListActor", NoParams)
                .await?,
            &["breakpointList", "actor"],
            "getBreakpointListActor",
        )?;
        let thread_configuration = actor_in(
            client
                .request(&watcher, "getThreadConfigurationActor", NoParams)
                .await?,
            &["configuration", "actor"],
            "getThreadConfigurationActor",
        )?;

        let state = Shared::default();
        client
            .request(&watcher, "watchTargets", json!({ "targetType": "frame" }))
            .await?;
        if let Err(error) = watch_bootstrap_resources(client, &watcher, &mut events, &state).await {
            // Firefox would otherwise go on announcing this tab's targets for nobody.
            unwatch(client, &watcher, &[], &[]);
            return Err(error);
        }
        // The reader broadcasts a notification before it routes the reply that
        // follows it, so the bootstrap sources are already queued here.
        drain(&mut events, &watcher, &state);

        let task = tokio::spawn(follow(events, watcher.clone(), Arc::clone(&state)));
        let follower = Arc::new(Follower(task.abort_handle()));
        Ok(Self {
            client: client.clone(),
            watcher,
            breakpoint_list,
            thread_configuration,
            state,
            follower,
        })
    }

    /// Attaches to the first tab whose URL starts with `url_prefix`.
    ///
    /// BiDi and RDP name tabs differently (a UUID and an actor), so the URL is
    /// how a tab driven with BiDi is found here. If several tabs show URLs with
    /// that prefix the first one is taken, which may not be yours: activate your
    /// tab and use [`Debugger::attach_selected`] instead.
    pub async fn attach_by_url(client: &RdpClient, url_prefix: &str) -> BidiResult<Self> {
        let tabs = client.list_tabs().await?;
        let tab = tabs
            .iter()
            .find(|tab| tab.url.starts_with(url_prefix))
            .ok_or_else(|| {
                BidiError::InternalError(format!("no tab has a URL starting with {url_prefix}"))
            })?;
        Self::attach(client, tab).await
    }

    /// Attaches to the selected tab.
    pub async fn attach_selected(client: &RdpClient) -> BidiResult<Self> {
        let tabs = client.list_tabs().await?;
        let tab = tabs
            .iter()
            .find(|tab| tab.selected)
            .ok_or_else(|| BidiError::InternalError("no tab is selected".to_string()))?;
        Self::attach(client, tab).await
    }

    /// Attaches to the tab showing the BiDi top-level browsing context `context`
    /// (a [`Tab`](crate::tab::Tab)'s `context_id()`).
    ///
    /// The tab is found with [`RdpClient::tab_for_context`]: by `browserId`, so
    /// tabs showing the same URL are told apart, and without activating the tab.
    /// Fails with a `no such frame` [`BidiError::ProtocolError`] when no tab
    /// shows the context (closed, unknown, or an iframe), before attaching.
    pub async fn attach_to_context(client: &RdpClient, context: &str) -> BidiResult<Self> {
        let tab =
            client
                .tab_for_context(context)
                .await?
                .ok_or_else(|| BidiError::ProtocolError {
                    error: codes::NO_SUCH_FRAME.to_string(),
                    message: format!("no tab shows the browsing context {context}"),
                    stacktrace: None,
                })?;
        Self::attach(client, &tab).await
    }

    /// The connection, for requests this type does not wrap.
    pub fn client(&self) -> &RdpClient {
        &self.client
    }

    /// The watcher actor of the tab.
    pub fn watcher(&self) -> &str {
        &self.watcher
    }

    /// The breakpoint list actor (watcher-level: its breakpoints survive navigations).
    pub fn breakpoint_list_actor(&self) -> &str {
        &self.breakpoint_list
    }

    /// The thread configuration actor (pause on exceptions).
    pub fn thread_configuration_actor(&self) -> &str {
        &self.thread_configuration
    }

    /// The thread actor of the current target. It changes on every navigation.
    ///
    /// If announcements were missed (see [`Debugger::sources_complete`]) the switch
    /// to a new target may have been missed too, and this actor may be gone until
    /// the next navigation.
    pub fn thread_actor(&self) -> String {
        self.target()
            .map(|target| target.thread_actor)
            .unwrap_or_default()
    }

    /// The console actor of the current target. It changes on every navigation.
    pub fn console_actor(&self) -> String {
        self.target()
            .map(|target| target.console_actor)
            .unwrap_or_default()
    }

    /// The sources of the current target known so far.
    ///
    /// Filled by a background task as Firefox announces them, and emptied when the
    /// tab navigates. Sources created by `evaluate*` are left out.
    pub fn sources(&self) -> Vec<SourceInfo> {
        read(&self.state).sources.clone()
    }

    /// `false` if announcements were missed (the event ring lagged), so
    /// [`Debugger::sources`] may lack some, and the target (thread and console
    /// actors) may be stale, until the next navigation.
    pub fn sources_complete(&self) -> bool {
        read(&self.state).sources_complete
    }

    /// The current target's `resources-available-array` packets that announce sources.
    pub fn on_sources(&self) -> EventFilter<RdpPacket> {
        self.on_resource("source")
    }

    /// The current target's `resources-available-array` packets that announce a
    /// thread state; read them with [`parse_thread_states`].
    ///
    /// One packet can carry several states: after a step Firefox sends `resumed`
    /// and the new `paused` together, so read every state, not only the first.
    pub fn on_thread_state(&self) -> EventFilter<RdpPacket> {
        self.on_resource("thread-state")
    }

    /// The text of a source. Big scripts come as a `longString`, fetched whole.
    pub async fn source_text(&self, source_actor: &str) -> BidiResult<String> {
        let reply = self
            .client
            .request(source_actor, "source", NoParams)
            .await?;
        let source = reply
            .body
            .get("source")
            .ok_or_else(|| BidiError::missing_field("source", "source"))?;
        self.client.text_of(source).await?.ok_or_else(|| {
            BidiError::InternalError(
                "source returned neither a string nor a longString grip".to_string(),
            )
        })
    }

    /// The first cached source whose text contains `needle`, and its line.
    ///
    /// The location has no column, so [`Debugger::set_breakpoint`] breaks at the
    /// first breakable position of that line: the column where the needle starts
    /// is rarely one, and Firefox ignores a breakpoint at any other column.
    /// [`locate`] gives the exact column.
    ///
    /// Texts are fetched one by one; a source whose actor is gone is skipped.
    pub async fn find_in_sources(
        &self,
        needle: &str,
    ) -> BidiResult<Option<(SourceInfo, BreakpointLocation)>> {
        for source in self.sources() {
            let Some(url) = source.url.clone() else {
                continue;
            };
            let text = match self.source_text(&source.actor).await {
                Ok(text) => text,
                Err(BidiError::ProtocolError { .. }) => continue,
                Err(error) => return Err(error),
            };
            if let Some(found) = locate(&url, &text, needle) {
                // Where the needle starts is rarely a breakable position, and the
                // breakpoint list ignores any other column silently.
                let location = BreakpointLocation {
                    column: None,
                    ..found
                };
                return Ok(Some((source, location)));
            }
        }
        Ok(None)
    }

    /// Sets a breakpoint, optionally conditional.
    ///
    /// Firefox needs the exact column of a breakable position. With `column: None`
    /// it is taken from the loaded sources with that URL (see
    /// [`Debugger::breakable_column`]), which must then exist; a column given by
    /// the caller needs no source, so a breakpoint can be set before its script
    /// loads. [`Debugger::set_breakpoint_resolved`] also says where it bound.
    pub async fn set_breakpoint(
        &self,
        location: &BreakpointLocation,
        condition: Option<&str>,
    ) -> BidiResult<()> {
        self.set_breakpoint_resolved(location, condition).await?;
        Ok(())
    }

    /// Sets a breakpoint like [`Debugger::set_breakpoint`] and returns where it
    /// bound: the location sent, column included, and whether a loaded source
    /// has the URL (`resolved: false` binds when a script with the URL loads).
    pub async fn set_breakpoint_resolved(
        &self,
        location: &BreakpointLocation,
        condition: Option<&str>,
    ) -> BidiResult<BoundBreakpoint> {
        let bound = self.resolve(location).await?;
        let mut options = json!({});
        if let Some(condition) = condition {
            options["condition"] = json!(condition);
        }
        let params = json!({ "location": location_json(&bound.location), "options": options });
        self.client
            .request(&self.breakpoint_list, "setBreakpoint", params)
            .await?;

        let mut state = write(&self.state);
        if !state.breakpoints.contains(&bound.location) {
            state.breakpoints.push(bound.location.clone());
        }
        Ok(bound)
    }

    /// The first breakable column of `line` (1-based) among the loaded sources
    /// with `url`, of the current target, of the tab's frames of another
    /// origin and of its workers when watched: what a column-less
    /// breakpoint binds to.
    ///
    /// A page has one source per inline `<script>`, all with the page's URL, so
    /// every one of them is asked (`getBreakpointPositionsCompressed`), in the
    /// order they were announced, until one has a position on the line. A
    /// source whose actor is gone (its worker stopped, its frame navigated) is
    /// skipped, and counts as not loaded.
    pub async fn breakable_column(&self, url: &str, line: u32) -> BidiResult<Breakable> {
        let query = json!({ "query": {
            "start": { "line": line, "column": 0 },
            "end": { "line": line + 1, "column": 0 },
        } });
        let mut found = Breakable::NotLoaded;
        for source in self
            .every_source()
            .into_iter()
            .filter(|source| source.url.as_deref() == Some(url))
        {
            let reply = match self
                .client
                .request(&source.actor, "getBreakpointPositionsCompressed", &query)
                .await
            {
                Ok(reply) => reply,
                Err(BidiError::ProtocolError { .. }) => continue,
                Err(error) => return Err(error),
            };
            found = Breakable::Nowhere;
            let column = reply.body["positions"][line.to_string()]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_u64)
                .min()
                .and_then(|column| u32::try_from(column).ok());
            if let Some(column) = column {
                return Ok(Breakable::At(column));
            }
        }
        Ok(found)
    }

    /// Removes a breakpoint set with [`Debugger::set_breakpoint`].
    pub async fn remove_breakpoint(&self, location: &BreakpointLocation) -> BidiResult<()> {
        let resolved = match self.remembered(location) {
            Some(resolved) => resolved,
            None => self.resolve(location).await?.location,
        };
        let params = json!({ "location": location_json(&resolved) });
        self.client
            .request(&self.breakpoint_list, "removeBreakpoint", params)
            .await?;
        write(&self.state)
            .breakpoints
            .retain(|known| *known != resolved);
        Ok(())
    }

    /// When to pause on exceptions. The setting survives navigations.
    pub async fn set_pause_on_exceptions(&self, mode: PauseOnExceptions) -> BidiResult<()> {
        let params = json!({ "configuration": mode.configuration() });
        self.client
            .request(&self.thread_configuration, "updateConfiguration", params)
            .await?;
        Ok(())
    }

    /// Pauses at the next JavaScript to run (`interrupt`) in the current
    /// target's thread.
    pub async fn pause(&self) -> BidiResult<()> {
        self.thread().pause().await
    }

    /// Resumes the current target's thread. Fails with `wrongState` if it is
    /// not paused. A frame's thread: [`Debugger::thread_of`].
    pub async fn resume(&self) -> BidiResult<()> {
        self.thread().resume().await
    }

    /// Runs to the next line of the current function.
    pub async fn step_over(&self) -> BidiResult<()> {
        self.thread().step_over().await
    }

    /// Steps into the call on the current line.
    pub async fn step_into(&self) -> BidiResult<()> {
        self.thread().step_into().await
    }

    /// Runs until the current function returns, pausing in its caller.
    pub async fn step_out(&self) -> BidiResult<()> {
        self.thread().step_out().await
    }

    /// `count` stack frames from `start`, while the current target's thread
    /// is paused.
    pub async fn frames(&self, start: u32, count: u32) -> BidiResult<Vec<FrameInfo>> {
        self.thread().frames(start, count).await
    }

    /// The scopes of a frame (`getEnvironment`), as Firefox sends them.
    pub async fn frame_environment(&self, frame_actor: &str) -> BidiResult<Value> {
        let reply = self
            .client
            .request(frame_actor, "getEnvironment", NoParams)
            .await?;
        Ok(reply.body)
    }

    /// Evaluates `expression` in a paused frame.
    ///
    /// The client's timeout applies twice: to the request and then to the
    /// `evaluationResult` that follows it.
    pub async fn evaluate_on_frame(
        &self,
        frame_actor: &str,
        expression: &str,
    ) -> BidiResult<Evaluation> {
        self.thread()
            .evaluate_on_frame(frame_actor, expression)
            .await
    }

    /// Evaluates `expression` in the page.
    pub async fn evaluate(&self, expression: &str) -> BidiResult<Evaluation> {
        self.thread().evaluate(expression).await
    }

    /// Removes the breakpoints this debugger set, then stops watching targets and
    /// resources (workers included, if watched).
    ///
    /// Unwatching does not remove breakpoints, hence the order. The unwatch
    /// requests are one-way: Firefox does not answer them. A paused thread stays
    /// paused: resume it first. A breakpoint list that is already gone (closed tab)
    /// counts as success.
    ///
    /// It detaches every clone: they share the breakpoints and the background task.
    pub async fn detach(self) -> BidiResult<()> {
        let (breakpoints, extra, workers) = {
            let mut state = write(&self.state);
            (
                std::mem::take(&mut state.breakpoints),
                std::mem::take(&mut state.extra_resources),
                std::mem::take(&mut state.workers),
            )
        };
        let mut first_error = None;
        for breakpoint in &breakpoints {
            let params = json!({ "location": location_json(breakpoint) });
            match self
                .client
                .request(&self.breakpoint_list, "removeBreakpoint", params)
                .await
            {
                Ok(_) | Err(BidiError::Disconnected) => {}
                Err(BidiError::ProtocolError { error, .. }) if error == "noSuchActor" => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }

        unwatch(&self.client, &self.watcher, &extra, &workers);
        self.follower.0.abort();
        first_error.map_or(Ok(()), Err)
    }

    /// Follows the tab's service workers too (`watchTargets` with
    /// `targetType: "service_worker"`): see [`Debugger::service_worker_targets`].
    ///
    /// Their resources then come through
    /// [`Debugger::on_service_worker_resource`] and
    /// [`Debugger::on_any_resource`], and breakpoints bind in their scripts.
    /// Their console messages need `watch_resources(&["console-message"])`
    /// and, in the profile, `dom.worker.console.dispatch_events_to_main_thread`
    /// set to `false` (see the README).
    ///
    /// Firefox announces a worker shortly *after* answering, so the list may
    /// still be empty when this returns. While they are watched, or being
    /// watched, a call sends nothing; [`Debugger::detach`] unwatches them. If
    /// Firefox refuses or does not answer, a one-way `unwatchTargets` undoes
    /// the request.
    pub async fn watch_service_workers(&self) -> BidiResult<()> {
        self.watch_kind(WorkerKind::Service).await
    }

    /// Stops following the tab's service workers: a one-way `unwatchTargets`,
    /// and they are forgotten at once, for good: Firefox does not announce
    /// their end, and announces a worker watched again under a new actor.
    /// Nothing is sent if they are not watched.
    pub fn unwatch_service_workers(&self) -> BidiResult<()> {
        self.unwatch_kind(WorkerKind::Service)
    }

    /// The tab's service workers alive, in the order announced; empty unless
    /// [`Debugger::watch_service_workers`] was called.
    ///
    /// Firefox stops an idle service worker (after 30 s by default) and starts
    /// it again on its next event, under a new target actor: the list changes
    /// on its own.
    pub fn service_worker_targets(&self) -> Vec<WorkerTarget> {
        self.workers_of(WorkerKind::Service)
    }

    /// The sources of the service worker target `target_actor` known so far;
    /// empty for an unknown worker. A worker's sources go with its target:
    /// while Firefox has it stopped there are none, and a column-less
    /// breakpoint on its script fails as not loaded (give the column).
    pub fn service_worker_sources(&self, target_actor: &str) -> Vec<SourceInfo> {
        self.sources_of(target_actor, |target| {
            target.worker_of(WorkerKind::Service).is_some()
        })
    }

    /// Resource packets of `resource_type` from the tab's service workers
    /// only: the packet's `from` is a [`WorkerTarget::actor`].
    pub fn on_service_worker_resource(
        &self,
        resource_type: impl Into<String>,
    ) -> EventFilter<RdpPacket> {
        self.resources_from(resource_type.into(), |state, packet| {
            from_worker(state, packet, WorkerKind::Service)
        })
    }

    /// Follows the tab's dedicated workers too (`watchTargets` with
    /// `targetType: "worker"`): those started with `new Worker()` by the
    /// tab's documents, its frames of another origin included, and by other
    /// workers. See [`Debugger::worker_targets`].
    ///
    /// Otherwise like [`Debugger::watch_service_workers`]: their resources come
    /// through [`Debugger::on_worker_resource`] and
    /// [`Debugger::on_any_resource`], breakpoints bind in their scripts, and
    /// they are announced shortly after the reply. Their console messages come
    /// from their own targets only with
    /// `dom.worker.console.dispatch_events_to_main_thread` set to `false`; by
    /// default they come from the page's target instead (see the README).
    pub async fn watch_workers(&self) -> BidiResult<()> {
        self.watch_kind(WorkerKind::Dedicated).await
    }

    /// Stops following the tab's dedicated workers: a one-way
    /// `unwatchTargets`, and they are forgotten at once, for good. Nothing is
    /// sent if they are not watched; the service workers are not touched.
    pub fn unwatch_workers(&self) -> BidiResult<()> {
        self.unwatch_kind(WorkerKind::Dedicated)
    }

    /// The tab's dedicated workers alive, in the order announced; empty
    /// unless [`Debugger::watch_workers`] was called. A worker ends when it is
    /// terminated or its document goes; service workers are not here.
    pub fn worker_targets(&self) -> Vec<WorkerTarget> {
        self.workers_of(WorkerKind::Dedicated)
    }

    /// The sources of the dedicated worker target `target_actor` known so
    /// far; empty for an unknown worker.
    pub fn worker_sources(&self, target_actor: &str) -> Vec<SourceInfo> {
        self.sources_of(target_actor, |target| {
            target.worker_of(WorkerKind::Dedicated).is_some()
        })
    }

    /// Resource packets of `resource_type` from the tab's dedicated workers
    /// only: the packet's `from` is a [`WorkerTarget::actor`].
    pub fn on_worker_resource(&self, resource_type: impl Into<String>) -> EventFilter<RdpPacket> {
        self.resources_from(resource_type.into(), |state, packet| {
            from_worker(state, packet, WorkerKind::Dedicated)
        })
    }

    /// Watches the workers of `kind`. Recorded before asking, so that a
    /// worker announced before the reply is followed.
    async fn watch_kind(&self, kind: WorkerKind) -> BidiResult<()> {
        {
            let mut state = write(&self.state);
            if state.workers.contains(&kind) {
                return Ok(());
            }
            state.workers.push(kind);
        }
        let params = json!({ "targetType": kind.target_type() });
        if let Err(error) = self
            .client
            .request(&self.watcher, "watchTargets", params)
            .await
        {
            // A request that timed out may still have reached Firefox.
            forget_workers(&self.state, kind);
            let _ = unwatch_workers_of(&self.client, &self.watcher, kind);
            return Err(error);
        }
        Ok(())
    }

    /// Stops watching the workers of `kind`, if they are watched.
    fn unwatch_kind(&self, kind: WorkerKind) -> BidiResult<()> {
        if !forget_workers(&self.state, kind) {
            return Ok(());
        }
        unwatch_workers_of(&self.client, &self.watcher, kind)
    }

    /// The workers of `kind` alive, in the order announced.
    fn workers_of(&self, kind: WorkerKind) -> Vec<WorkerTarget> {
        read(&self.state)
            .others
            .iter()
            .filter_map(|other| other.target.worker_of(kind))
            .cloned()
            .collect()
    }

    /// Watches extra watcher resources (e.g. `"websocket"`, `"error-message"`).
    ///
    /// Sends `watchResources` for types not watched yet (no duplicate requests),
    /// remembering them in the shared state. Watching `"source"` or
    /// `"thread-state"` again is a no-op.
    pub async fn watch_resources(&self, types: &[&str]) -> BidiResult<()> {
        let to_watch = {
            let state = read(&self.state);
            filter_types(&state.extra_resources, types, |extra, t| {
                !extra.iter().any(|k| k == t)
            })
        };
        if to_watch.is_empty() {
            return Ok(());
        }
        let params = json!({ "resourceTypes": to_watch });
        self.client
            .request(&self.watcher, "watchResources", params)
            .await?;
        let mut state = write(&self.state);
        for t in to_watch {
            if !state.extra_resources.iter().any(|k| k == t) {
                state.extra_resources.push(t.to_string());
            }
        }
        Ok(())
    }

    /// Stops watching the given extra resources.
    ///
    /// Sends a one-way `unwatchResources` for the extra types currently watched.
    /// `"source"` and `"thread-state"` are never unwatched while the debugger is attached.
    pub fn unwatch_resources(&self, types: &[&str]) -> BidiResult<()> {
        let to_unwatch = {
            let state = read(&self.state);
            filter_types(&state.extra_resources, types, |extra, t| {
                extra.iter().any(|k| k == t)
            })
        };
        if to_unwatch.is_empty() {
            return Ok(());
        }
        let params = json!({ "resourceTypes": to_unwatch });
        self.client
            .send_oneway(&self.watcher, "unwatchResources", params)?;
        write(&self.state)
            .extra_resources
            .retain(|k| !to_unwatch.contains(&k.as_str()));
        Ok(())
    }

    /// All resources currently watched (`"source"`, `"thread-state"`, plus any extra types).
    pub fn watched_resources(&self) -> Vec<String> {
        let mut watched =
            Vec::with_capacity(RESOURCE_TYPES.len() + read(&self.state).extra_resources.len());
        watched.extend(RESOURCE_TYPES.iter().map(|&s| s.to_string()));
        watched.extend(read(&self.state).extra_resources.clone());
        watched
    }

    fn target(&self) -> Option<TargetForm> {
        read(&self.state).target.clone()
    }

    /// Resource packets of `resource_type` from the current target.
    pub fn on_resource(&self, resource_type: impl Into<String>) -> EventFilter<RdpPacket> {
        self.resources_from(resource_type.into(), from_current_target)
    }

    /// Resource packets of `resource_type` from the current target, from any
    /// of the tab's frames of another origin ([`Debugger::frame_targets`]),
    /// or from its workers when watched ([`Debugger::worker_targets`],
    /// [`Debugger::service_worker_targets`]): the packet's `from` says which.
    pub fn on_any_resource(&self, resource_type: impl Into<String>) -> EventFilter<RdpPacket> {
        self.resources_from(resource_type.into(), from_any_target)
    }

    /// Resource packets of `resource_type` from the targets `counts` accepts.
    fn resources_from(
        &self,
        resource_type: String,
        counts: fn(&Shared, &RdpPacket) -> bool,
    ) -> EventFilter<RdpPacket> {
        let state = Arc::clone(&self.state);
        let watcher = self.watcher.clone();
        EventFilter::with_predicate(self.client.subscribe(), move |packet| {
            // The background task may not have seen a target switch yet. The new
            // target (the tab's, a frame's or a worker's) is announced on
            // this stream before its resources, so applying it here keeps a pause
            // right after a reload, or a frame's or a worker's first resources,
            // from being dropped.
            if is_target_form(packet) {
                apply(packet, &watcher, &state);
                return false;
            }
            counts(&state, packet) && !parse_resources(packet, &resource_type).is_empty()
        })
    }

    /// The thread states of the current target, of the tab's frames of
    /// another origin and of its workers when watched; read them with
    /// [`parse_thread_states`], and tell the targets apart by the packet's
    /// `from` (a [`FrameTarget::actor`] or a [`WorkerTarget::actor`]).
    pub fn on_any_thread_state(&self) -> EventFilter<RdpPacket> {
        self.on_any_resource("thread-state")
    }

    /// The thread of the current target (the tab's top-level document).
    pub fn thread(&self) -> TargetThread {
        TargetThread::new(&self.client, &self.thread_actor(), &self.console_actor())
    }

    /// The thread of the target `target_actor`: the current one, one of the
    /// tab's frames of another origin, or one of its workers (when
    /// watched); `None` for a target this tab does not have (gone, or never
    /// announced).
    pub fn thread_of(&self, target_actor: &str) -> Option<TargetThread> {
        let state = read(&self.state);
        if let Some(current) = state.target.as_ref().filter(|t| t.actor == target_actor) {
            return Some(TargetThread::new(
                &self.client,
                &current.thread_actor,
                &current.console_actor,
            ));
        }
        state
            .others
            .iter()
            .find(|other| other.target.actor() == target_actor)
            .map(|other| other.target.thread(&self.client))
    }

    /// The tab's frames of another origin alive, in the order announced.
    ///
    /// Same-origin iframes share their parent's target, thread and sources:
    /// they are not here.
    pub fn frame_targets(&self) -> Vec<FrameTarget> {
        self.others(OtherTarget::frame)
    }

    /// The sources of the frame target `target_actor` known so far; empty
    /// for an unknown frame. Sources created by `evaluate*` are left out.
    pub fn frame_sources(&self, target_actor: &str) -> Vec<SourceInfo> {
        self.sources_of(target_actor, |target| target.frame().is_some())
    }

    /// The sources of the other target `target_actor`, if `kind` accepts it.
    fn sources_of(&self, target_actor: &str, kind: fn(&OtherTarget) -> bool) -> Vec<SourceInfo> {
        read(&self.state)
            .others
            .iter()
            .find(|other| kind(&other.target) && other.target.actor() == target_actor)
            .map(|other| other.sources.clone())
            .unwrap_or_default()
    }

    /// The sources of the current target and of every other target (frames,
    /// workers): what a breakpoint by URL can bind in.
    fn every_source(&self) -> Vec<SourceInfo> {
        let state = read(&self.state);
        let others = state.others.iter().flat_map(|other| other.sources.iter());
        state.sources.iter().chain(others).cloned().collect()
    }

    /// The other targets `pick` keeps, in the order announced.
    fn others<T: Clone>(&self, pick: fn(&OtherTarget) -> Option<&T>) -> Vec<T> {
        read(&self.state)
            .others
            .iter()
            .filter_map(|other| pick(&other.target))
            .cloned()
            .collect()
    }

    /// A breakpoint set earlier for the same place, when the caller gives no column.
    fn remembered(&self, location: &BreakpointLocation) -> Option<BreakpointLocation> {
        read(&self.state)
            .breakpoints
            .iter()
            .find(|known| {
                known.source_url == location.source_url
                    && known.line == location.line
                    && location
                        .column
                        .is_none_or(|column| known.column == Some(column))
            })
            .cloned()
    }

    /// `location` with its column; the first breakable position of the line if none is given.
    async fn resolve(&self, location: &BreakpointLocation) -> BidiResult<BoundBreakpoint> {
        let url = &location.source_url;
        if location.column.is_some() {
            let resolved = self
                .every_source()
                .iter()
                .any(|source| source.url.as_deref() == Some(url.as_str()));
            return Ok(BoundBreakpoint {
                location: location.clone(),
                resolved,
            });
        }

        let line = location.line;
        match self.breakable_column(url, line).await? {
            Breakable::At(column) => Ok(BoundBreakpoint {
                location: BreakpointLocation {
                    column: Some(column),
                    ..location.clone()
                },
                resolved: true,
            }),
            Breakable::NotLoaded => Err(invalid_argument(format!(
                "no loaded source has the URL {url}; give the column"
            ))),
            Breakable::Nowhere => Err(invalid_argument(format!(
                "line {line} of {url} has no breakable position"
            ))),
        }
    }
}

/// The error for a request the debugger refuses before sending it.
fn invalid_argument(message: String) -> BidiError {
    BidiError::refused(codes::INVALID_ARGUMENT, message)
}

/// `{sourceUrl, line, column}` as the breakpoint list expects it.
fn location_json(location: &BreakpointLocation) -> Value {
    json!({ "sourceUrl": location.source_url, "line": location.line, "column": location.column })
}

/// Whether `packet` was sent by the current top-level target.
fn from_current_target(state: &Shared, packet: &RdpPacket) -> bool {
    let state = read(state);
    let current = state.target.as_ref().map(|target| target.actor.as_str());
    current.is_some() && packet.from.as_deref() == current
}

/// The top-level target a `target-available-form` announces, if it is one.
fn top_level_target(body: &Value) -> Option<TargetForm> {
    let target = body.get("target")?;
    if target.get("isTopLevelTarget") != Some(&Value::Bool(true)) {
        return None;
    }
    Some(TargetForm {
        actor: str_at(target, &["actor"])?.to_string(),
        thread_actor: str_at(target, &["threadActor"])?.to_string(),
        console_actor: str_at(target, &["consoleActor"])?.to_string(),
    })
}

/// Whether `packet` announces a target or its end (`target-*-form`).
fn is_target_form(packet: &RdpPacket) -> bool {
    matches!(
        packet.r#type.as_deref(),
        Some("target-available-form" | "target-destroyed-form")
    )
}

/// Whether `packet` was sent by the current top-level target or by one of
/// the tab's other targets (frames, workers).
fn from_any_target(state: &Shared, packet: &RdpPacket) -> bool {
    let Some(from) = packet.from.as_deref() else {
        return false;
    };
    let state = read(state);
    state.target.as_ref().is_some_and(|t| t.actor == from)
        || state
            .others
            .iter()
            .any(|other| other.target.actor() == from)
}

/// Whether `packet` was sent by one of the tab's workers of `kind`.
fn from_worker(state: &Shared, packet: &RdpPacket, kind: WorkerKind) -> bool {
    let Some(from) = packet.from.as_deref() else {
        return false;
    };
    read(state).others.iter().any(|other| {
        let worker = other.target.worker_of(kind);
        worker.is_some_and(|worker| worker.actor == from)
    })
}

/// Stops following the workers of `kind`, forgetting them for good; whether
/// they were followed.
fn forget_workers(state: &Shared, kind: WorkerKind) -> bool {
    let mut state = write(state);
    let workers: Vec<String> = state
        .others
        .iter()
        .filter_map(|other| other.target.worker_of(kind))
        .map(|worker| worker.actor.clone())
        .collect();
    for actor in &workers {
        state.end(actor);
    }
    let watched = state.workers.contains(&kind);
    state.workers.retain(|watched| *watched != kind);
    watched
}

/// Stops watching the tab's workers of `kind`: one-way, Firefox never answers.
fn unwatch_workers_of(client: &RdpClient, watcher: &str, kind: WorkerKind) -> BidiResult<()> {
    let params = json!({ "targetType": kind.target_type() });
    client.send_oneway(watcher, "unwatchTargets", params)
}

/// Adds the sources `packet` announces to `known`, but those `evaluate*`
/// creates (each one announces one: they would pile up) and those known.
fn add_sources(known: &mut Vec<SourceInfo>, packet: &RdpPacket) {
    for source in parse_sources(packet) {
        let evaluation = source.introduction_type.as_deref() == Some("debugger eval");
        if !evaluation && !known.iter().any(|seen| seen.actor == source.actor) {
            known.push(source);
        }
    }
}

/// Records the frame or worker a `target-available-form` announces
/// (replacing one with the same actor), or forgets the target a
/// `target-destroyed-form` ends, with its sources.
fn apply_other_form(packet: &RdpPacket, state: &Shared) {
    let mut state = write(state);
    if packet.r#type.as_deref() == Some("target-destroyed-form") {
        if let Some(actor) = str_at(&packet.body, &["target", "actor"]) {
            state.end(actor);
        }
        return;
    }
    let Some(target) = OtherTarget::from_form(&packet.body, &state.workers) else {
        return;
    };
    // Applied by the background task and by every filter: only once, and
    // never again once it ended.
    let ended = state.ended.iter().any(|actor| actor == target.actor());
    if ended || state.others.iter().any(|other| other.target == target) {
        return;
    }
    state
        .others
        .retain(|other| other.target.actor() != target.actor());
    state.others.push(OtherState {
        target,
        sources: Vec::new(),
    });
}

/// Updates the state with one notification of the connection.
///
/// Several tabs can share a connection, so only this watcher's targets and the
/// resources of the current target and of the tab's other targets count.
fn apply(packet: &RdpPacket, watcher: &str, state: &Shared) {
    if is_target_form(packet) && packet.from.as_deref() == Some(watcher) {
        apply_other_form(packet, state);
    }
    match packet.r#type.as_deref() {
        Some("target-available-form") if packet.from.as_deref() == Some(watcher) => {
            if let Some(target) = top_level_target(&packet.body) {
                let mut state = write(state);
                // Applied by the background task and by every filter: only once.
                let known = state.target.as_ref().map(|current| current.actor.as_str());
                if known == Some(target.actor.as_str()) {
                    return;
                }
                // The sources died with the previous target.
                state.target = Some(target);
                state.sources.clear();
                state.sources_complete = true;
            }
        }
        Some("resources-available-array") if from_current_target(state, packet) => {
            add_sources(&mut write(state).sources, packet);
        }
        Some("resources-available-array") => {
            let mut state = write(state);
            let from = packet.from.as_deref();
            let other = state
                .others
                .iter_mut()
                .find(|other| Some(other.target.actor()) == from);
            if let Some(other) = other {
                add_sources(&mut other.sources, packet);
            }
        }
        _ => {}
    }
}

/// Waits for the first top-level target, then watches the sources and thread states.
async fn watch_bootstrap_resources(
    client: &RdpClient,
    watcher: &str,
    events: &mut broadcast::Receiver<RdpPacket>,
    state: &Shared,
) -> BidiResult<()> {
    wait_for_target(events, watcher, state, client.default_timeout()).await?;
    let params = json!({ "resourceTypes": RESOURCE_TYPES });
    client.request(watcher, "watchResources", params).await?;
    Ok(())
}

/// Stops watching resources and targets, the `workers` kinds too. Best effort
/// and one-way: Firefox never answers these, and a dead connection has already
/// dropped the watcher.
fn unwatch(client: &RdpClient, watcher: &str, extra: &[String], workers: &[WorkerKind]) {
    let mut all: Vec<&str> = RESOURCE_TYPES.to_vec();
    all.extend(extra.iter().map(String::as_str));
    let resources = json!({ "resourceTypes": all });
    let _ = client.send_oneway(watcher, "unwatchResources", resources);
    let _ = client.send_oneway(watcher, "unwatchTargets", json!({ "targetType": "frame" }));
    for kind in WorkerKind::ALL
        .into_iter()
        .filter(|kind| workers.contains(kind))
    {
        let _ = unwatch_workers_of(client, watcher, kind);
    }
}

/// Filters `requested` types according to `pred` against currently watched extra types.
fn filter_types<'a>(
    extra: &[String],
    requested: &[&'a str],
    pred: impl Fn(&[String], &str) -> bool,
) -> Vec<&'a str> {
    requested
        .iter()
        .copied()
        .filter(|&t| !RESOURCE_TYPES.contains(&t) && pred(extra, t))
        .fold(Vec::new(), |mut acc, t| {
            if !acc.contains(&t) {
                acc.push(t);
            }
            acc
        })
}

/// Waits for the first top-level target, applying what arrives meanwhile.
async fn wait_for_target(
    events: &mut broadcast::Receiver<RdpPacket>,
    watcher: &str,
    state: &Shared,
    limit: Duration,
) -> BidiResult<()> {
    let deadline = Instant::now() + limit;
    while read(state).target.is_none() {
        match timeout_at(deadline, events.recv()).await {
            Ok(Ok(packet)) => apply(&packet, watcher, state),
            Ok(Err(RecvError::Lagged(_))) => write(state).sources_complete = false,
            Ok(Err(RecvError::Closed)) => return Err(BidiError::Disconnected),
            Err(_) => {
                return Err(BidiError::Timeout {
                    method: "watchTargets".to_string(),
                    timeout: limit,
                });
            }
        }
    }
    Ok(())
}

/// Applies every notification already queued.
fn drain(events: &mut broadcast::Receiver<RdpPacket>, watcher: &str, state: &Shared) {
    loop {
        match events.try_recv() {
            Ok(packet) => apply(&packet, watcher, state),
            Err(TryRecvError::Lagged(_)) => write(state).sources_complete = false,
            Err(TryRecvError::Empty | TryRecvError::Closed) => return,
        }
    }
}

/// Background task: keeps the state up to date until the connection closes.
async fn follow(mut events: broadcast::Receiver<RdpPacket>, watcher: String, state: Shared) {
    loop {
        match events.recv().await {
            Ok(packet) => apply(&packet, &watcher, &state),
            // Announcements were missed: the cache may lack sources.
            Err(RecvError::Lagged(_)) => write(&state).sources_complete = false,
            Err(RecvError::Closed) => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::BidiError;
    use crate::test_support::{
        MockServer, RdpOverride, fixture, rdp_context_lookup, rdp_firefox_like, rdp_lookup_answers,
        rdp_reply,
    };
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::{Instant, sleep, timeout};
    use tokio_stream::StreamExt;

    const TIMEOUT: Duration = Duration::from_secs(1);
    const QUIET: Duration = Duration::from_millis(100);
    const WAIT: Duration = Duration::from_secs(2);

    // Actors of the fixtures the mock answers the bootstrap with.
    const TAB: &str = "server1.conn1.tabDescriptor1";
    const WATCHER: &str = "server1.conn1.watcher3";
    const BP_LIST: &str = "server1.conn1.breakpoint-list4";
    const THREAD_CFG: &str = "server1.conn1.thread-configuration5";
    const TARGET: &str = "server1.conn1.watcher2.process7//windowGlobalTarget2";
    const THREAD: &str = "server1.conn1.watcher2.process7//thread1";
    const CONSOLE: &str = "server1.conn1.watcher2.process7//consoleActor3";
    const SOURCE: &str = "server1.conn1.watcher2.process7//source18";
    const PAGE: &str = "https://example.com/test.html";

    async fn client_for(server: &MockServer, limit: Duration) -> RdpClient {
        RdpClient::connect(&server.host(), limit)
            .await
            .expect("connect")
    }

    /// A debugger attached through the mock, with the bootstrap commands consumed.
    async fn attached(overrides: Vec<RdpOverride>) -> (MockServer, Debugger) {
        let mut server = MockServer::start_rdp(rdp_firefox_like(overrides)).await;
        let client = client_for(&server, TIMEOUT).await;
        let debugger = Debugger::attach_selected(&client).await.expect("attach");
        server.next_command_named("watchResources").await;
        (server, debugger)
    }

    fn failure<T>(result: BidiResult<T>) -> BidiError {
        match result {
            Err(error) => error,
            Ok(_) => panic!("expected an error"),
        }
    }

    fn location(source_url: &str, line: u32, column: Option<u32>) -> BreakpointLocation {
        BreakpointLocation {
            source_url: source_url.to_string(),
            line,
            column,
        }
    }

    /// Waits until `condition` holds, failing the test after 2 s.
    async fn eventually(what: &str, condition: impl Fn() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "{what} did not happen within 2 s"
            );
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn sources_announced(from: &str, sources: Value) -> Value {
        json!({ "type": "resources-available-array", "from": from, "array": [["source", sources]] })
    }

    fn is_invalid_argument(error: &BidiError) -> bool {
        matches!(error, BidiError::ProtocolError { error, .. } if error == "invalid argument")
    }

    /// DBG-01: `attach` runs the watcher bootstrap in order, without `thread.attach`.
    #[tokio::test]
    async fn attach_runs_watcher_bootstrap_in_order() {
        // Given a mock Firefox and its tab
        let mut server = MockServer::start_rdp(rdp_firefox_like(vec![])).await;
        let client = client_for(&server, TIMEOUT).await;
        let tabs = client.list_tabs().await.expect("tabs");
        server.next_command_named("listTabs").await;

        // When the debugger attaches
        let debugger = Debugger::attach(&client, &tabs[0]).await.expect("attach");

        // Then the server saw the watcher bootstrap, in order
        let get_watcher = server.next_command().await;
        assert_eq!(get_watcher["to"], TAB);
        assert_eq!(get_watcher["type"], "getWatcher");
        assert_eq!(get_watcher["isServerTargetSwitchingEnabled"], true);
        for kind in ["getBreakpointListActor", "getThreadConfigurationActor"] {
            let command = server.next_command().await;
            assert_eq!(
                (command["to"].as_str(), command["type"].as_str()),
                (Some(WATCHER), Some(kind))
            );
        }
        let targets = server.next_command().await;
        assert_eq!(targets["type"], "watchTargets");
        assert_eq!(targets["targetType"], "frame");
        let resources = server.next_command().await;
        assert_eq!(resources["type"], "watchResources");
        assert_eq!(
            resources["resourceTypes"],
            json!(["source", "thread-state"])
        );
        // And nothing else, no thread.attach in particular
        server.assert_no_command(QUIET).await;
        // And the actors come from the target form
        assert_eq!(debugger.watcher(), WATCHER);
        assert_eq!(debugger.thread_actor(), THREAD);
        assert_eq!(debugger.console_actor(), CONSOLE);
    }

    /// DBG-02: `attach` finds the target whether it is announced before or after the reply.
    #[tokio::test]
    async fn attach_catches_early_target() {
        // Given a Firefox that announces the target only after answering watchTargets
        let late = vec![
            rdp_reply(WATCHER, json!({})),
            rdp_reply(WATCHER, fixture("rdp/target-available.json")),
        ];
        let (_server, debugger) = attached(vec![((WATCHER, "watchTargets"), late)]).await;

        // Then attaching still found it (the early case is DBG-01)
        assert_eq!(debugger.thread_actor(), THREAD);
    }

    /// DBG-03: `attach` fails clearly when no top-level target appears.
    #[tokio::test]
    async fn attach_without_top_level_target_times_out() {
        // Given a Firefox that announces no target
        let silent_targets = vec![(
            (WATCHER, "watchTargets"),
            vec![rdp_reply(WATCHER, json!({}))],
        )];
        let server = MockServer::start_rdp(rdp_firefox_like(silent_targets)).await;
        let client = client_for(&server, Duration::from_millis(300)).await;

        // When the debugger attaches
        let error = failure(Debugger::attach_selected(&client).await);

        // Then it times out naming watchTargets
        assert!(
            matches!(&error, BidiError::Timeout { method, .. } if method == "watchTargets"),
            "{error:?}"
        );
    }

    fn tabs(list: Value) -> Vec<RdpOverride> {
        vec![(
            ("root", "listTabs"),
            vec![rdp_reply("root", json!({ "tabs": list }))],
        )]
    }

    /// DBG-04: `attach_by_url` picks the descriptor by URL prefix.
    #[tokio::test]
    async fn attach_by_url_picks_by_prefix() {
        // Given two tabs
        let list = json!([
            { "actor": "tabA", "url": "about:blank", "selected": true },
            { "actor": "tabB", "url": "https://www.rust-lang.org/" },
        ]);
        let mut server = MockServer::start_rdp(rdp_firefox_like(tabs(list))).await;
        let client = client_for(&server, TIMEOUT).await;

        // When attaching by the prefix of the second
        Debugger::attach_by_url(&client, "https://www.rust-lang.org")
            .await
            .expect("attach");

        // Then its watcher was asked for
        assert_eq!(server.next_command_named("getWatcher").await["to"], "tabB");
        // And a prefix no tab has fails naming it
        let error = failure(Debugger::attach_by_url(&client, "https://nope").await);
        assert!(
            matches!(&error, BidiError::InternalError(message) if message.contains("https://nope")),
            "{error:?}"
        );
    }

    /// DBG-05: `attach_selected` picks the selected descriptor.
    #[tokio::test]
    async fn attach_selected_picks_selected_tab() {
        // Given two tabs, the second selected
        let list = json!([{ "actor": "tabA", "url": "a" }, { "actor": "tabB", "url": "b", "selected": true }]);
        let mut server = MockServer::start_rdp(rdp_firefox_like(tabs(list))).await;
        let client = client_for(&server, TIMEOUT).await;

        // When attaching to the selected one
        Debugger::attach_selected(&client).await.expect("attach");

        // Then it is the second
        assert_eq!(server.next_command_named("getWatcher").await["to"], "tabB");
        // And with no selected tab it fails
        let none = json!([{ "actor": "tabA", "url": "a" }]);
        let server = MockServer::start_rdp(rdp_firefox_like(tabs(none))).await;
        let client = client_for(&server, TIMEOUT).await;
        let error = failure(Debugger::attach_selected(&client).await);
        assert!(matches!(error, BidiError::InternalError(_)), "{error:?}");
    }

    /// DBG-06: Sources from the bootstrap and from later notifications are cached.
    #[tokio::test]
    async fn sources_are_cached_from_notifications() {
        // Given an attached debugger, whose bootstrap announced one source
        let (server, debugger) = attached(vec![]).await;
        assert_eq!(
            debugger.sources().len(),
            1,
            "the bootstrap source is cached by attach"
        );
        assert!(debugger.sources_complete());

        // When the target announces another source
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "source99", "url": "https://x/app.js" }]),
        ));

        // Then the cache eventually holds both
        eventually("the second source", || debugger.sources().len() == 2).await;
        assert!(
            debugger
                .sources()
                .iter()
                .any(|source| source.actor == "source99")
        );
    }

    /// DBG-07: `source_text` returns plain strings and resolves `longString` grips.
    #[tokio::test]
    async fn source_text_resolves_long_strings() {
        // Given a short source and a long one, as Firefox sends them
        let grip = "server1.conn0.longString2";
        let (mut server, debugger) = attached(vec![
            (
                (SOURCE, "source"),
                vec![rdp_reply(SOURCE, json!({ "source": "let a = 1;" }))],
            ),
            (
                ("source8", "source"),
                vec![rdp_reply("source8", fixture("rdp/source-long-string.json"))],
            ),
            (
                (grip, "substring"),
                vec![rdp_reply(
                    grip,
                    json!({ "substring": "function hugeScript() {}" }),
                )],
            ),
        ])
        .await;

        // Then the short one is returned as is
        assert_eq!(
            debugger.source_text(SOURCE).await.expect("text"),
            "let a = 1;"
        );
        // And the long one is fetched whole through its grip
        let long = debugger.source_text("source8").await.expect("text");
        assert_eq!(long, "function hugeScript() {}");
        let substring = server.next_command_named("substring").await;
        assert_eq!(
            (substring["start"].as_u64(), substring["end"].as_u64()),
            (Some(0), Some(150_000))
        );
    }

    /// DBG-08: `set_breakpoint` sends the location to the breakpoint list.
    #[tokio::test]
    async fn set_breakpoint_sends_location_and_options() {
        // Given an attached debugger
        let (mut server, debugger) = attached(vec![]).await;

        // When a breakpoint with a column and a condition is set
        let at = location("https://x/app.js", 12, Some(4));
        debugger
            .set_breakpoint(&at, Some("a > 1"))
            .await
            .expect("set");

        // Then the breakpoint list received it, with no source needed
        let command = server.next_command().await;
        assert_eq!(command["to"], BP_LIST);
        assert_eq!(command["type"], "setBreakpoint");
        assert_eq!(
            command["location"],
            json!({ "sourceUrl": "https://x/app.js", "line": 12, "column": 4 })
        );
        assert_eq!(command["options"], json!({ "condition": "a > 1" }));
        // And without a condition the options are empty
        debugger.set_breakpoint(&at, None).await.expect("set");
        assert_eq!(server.next_command().await["options"], json!({}));
    }

    /// DBG-09: `remove_breakpoint` sends the same location.
    #[tokio::test]
    async fn remove_breakpoint_sends_location() {
        // Given a breakpoint that was set
        let (mut server, debugger) = attached(vec![]).await;
        let at = location("https://x/app.js", 12, Some(4));
        debugger.set_breakpoint(&at, None).await.expect("set");
        server.next_command().await;

        // When it is removed
        debugger.remove_breakpoint(&at).await.expect("removed");

        // Then the breakpoint list saw the same location
        let command = server.next_command().await;
        assert_eq!(
            (command["to"].as_str(), command["type"].as_str()),
            (Some(BP_LIST), Some("removeBreakpoint"))
        );
        assert_eq!(
            command["location"],
            json!({ "sourceUrl": "https://x/app.js", "line": 12, "column": 4 })
        );
        // And it is no longer remembered
        assert!(debugger.state.read().expect("lock").breakpoints.is_empty());
    }

    /// DBG-10: `set_pause_on_exceptions` maps the mode.
    #[tokio::test]
    async fn pause_on_exceptions_modes_map_to_configuration() {
        let (mut server, debugger) = attached(vec![]).await;
        for mode in [
            PauseOnExceptions::None,
            PauseOnExceptions::Uncaught,
            PauseOnExceptions::All,
        ] {
            debugger.set_pause_on_exceptions(mode).await.expect("set");
            let command = server.next_command().await;
            assert_eq!(command["to"], THREAD_CFG);
            assert_eq!(command["type"], "updateConfiguration");
            assert_eq!(command["configuration"], mode.configuration(), "{mode:?}");
        }
    }

    /// DBG-11: `resume` and the step helpers send the right `resumeLimit`.
    #[tokio::test]
    async fn resume_and_steps_send_resume_limit() {
        let (mut server, debugger) = attached(vec![]).await;
        debugger.resume().await.expect("resume");
        debugger.step_over().await.expect("next");
        debugger.step_into().await.expect("step");
        debugger.step_out().await.expect("finish");
        let expected = [
            Value::Null,
            json!({ "type": "next" }),
            json!({ "type": "step" }),
            json!({ "type": "finish" }),
        ];
        for limit in expected {
            let command = server.next_command().await;
            assert_eq!(
                (command["to"].as_str(), command["type"].as_str()),
                (Some(THREAD), Some("resume"))
            );
            // `resumeLimit: null` must be present: a plain resume
            assert_eq!(command.get("resumeLimit"), Some(&limit));
        }
    }

    /// DBG-12: `pause` interrupts the thread.
    #[tokio::test]
    async fn pause_interrupts_thread() {
        let (mut server, debugger) = attached(vec![]).await;
        debugger.pause().await.expect("pause");
        let command = server.next_command().await;
        assert_eq!(
            (command["to"].as_str(), command["type"].as_str()),
            (Some(THREAD), Some("interrupt"))
        );
        assert_eq!(command["when"], "onNext");
    }

    fn console_answers(packets: Vec<Value>) -> Vec<RdpOverride> {
        let replies = packets
            .into_iter()
            .map(|packet| rdp_reply(CONSOLE, packet))
            .collect();
        vec![((CONSOLE, "evaluateJSAsync"), replies)]
    }

    /// DBG-13: `evaluate_on_frame` correlates `evaluationResult` by `resultID`.
    #[tokio::test]
    async fn evaluate_on_frame_correlates_result_id() {
        // Given a console that reports someone else's result first
        let (mut server, debugger) = attached(console_answers(vec![
            json!({ "resultID": "r-2" }),
            json!({ "type": "evaluationResult", "resultID": "r-1", "result": "other" }),
            json!({ "type": "evaluationResult", "resultID": "r-2", "result": "en-US" }),
        ]))
        .await;

        // When an expression is evaluated on a frame
        let evaluation = debugger
            .evaluate_on_frame("frame5", "current_lang")
            .await
            .expect("evaluated");

        // Then the console saw the text and the frame
        let command = server.next_command().await;
        assert_eq!(command["text"], "current_lang");
        assert_eq!(command["frameActor"], "frame5");
        // And the result is the one with our resultID
        assert_eq!(evaluation.result, "en-US");
        assert!(evaluation.exception.is_none());
    }

    /// DBG-14: An expression that throws is reported in `Evaluation::exception`, not as an error.
    #[tokio::test]
    async fn thrown_expression_is_reported_as_exception() {
        let (_server, debugger) = attached(console_answers(vec![
            json!({ "resultID": "r-1" }),
            json!({ "type": "evaluationResult", "resultID": "r-1", "exception": { "type": "object", "class": "Error" } }),
        ]))
        .await;
        let evaluation = debugger
            .evaluate("throw new Error('x')")
            .await
            .expect("not an error");
        assert_eq!(
            evaluation.exception.expect("an exception")["class"],
            "Error"
        );
    }

    /// DBG-30: `evaluate` without a frame omits `frameActor`.
    #[tokio::test]
    async fn evaluate_without_frame_omits_frame_actor() {
        let (mut server, debugger) = attached(console_answers(vec![
            json!({ "resultID": "r-1" }),
            json!({ "type": "evaluationResult", "resultID": "r-1", "result": 2 }),
        ]))
        .await;
        assert_eq!(
            debugger.evaluate("1 + 1").await.expect("evaluated").result,
            2
        );
        let command = server.next_command().await;
        assert_eq!(command["text"], "1 + 1");
        assert!(command.get("frameActor").is_none(), "{command}");
    }

    /// The console answers an evaluation with `{resultID}`, then with the
    /// captured `evaluationResult` `name`, re-addressed to come from it.
    fn captured_evaluation(name: &str) -> Vec<RdpOverride> {
        let result = fixture(name);
        console_answers(vec![json!({ "resultID": result["resultID"] }), result])
    }

    /// DBG-90: `evaluate_on_object` binds the object of a grip as `_self`, in no frame.
    #[tokio::test]
    async fn evaluate_on_object_binds_the_object_as_self() {
        // Given a console that answers the JSON text of an object
        let (mut server, debugger) = attached(console_answers(vec![
            json!({ "resultID": "r-1" }),
            json!({ "type": "evaluationResult", "resultID": "r-1", "result": "{\"g\":1}" }),
        ]))
        .await;

        // When an expression is evaluated on the object of a grip
        let evaluation = debugger
            .thread()
            .evaluate_on_object("obj23", "JSON.stringify(_self)")
            .await
            .expect("evaluated");

        // Then the console saw the text and the object, and no frame
        let command = server.next_command().await;
        assert_eq!(command["to"], CONSOLE);
        assert_eq!(command["type"], "evaluateJSAsync");
        assert_eq!(command["text"], "JSON.stringify(_self)");
        assert_eq!(command["selectedObjectActor"], "obj23");
        assert!(command.get("frameActor").is_none(), "{command}");
        // And the result is the object's JSON text
        assert_eq!(evaluation.result, "{\"g\":1}");
    }

    /// DBG-91: `evaluate_with` sends its parameters as given: an object in a paused frame.
    #[tokio::test]
    async fn evaluate_with_sends_the_params_as_given() {
        // Given a console that answers an evaluation
        let (mut server, debugger) = attached(console_answers(vec![
            json!({ "resultID": "r-1" }),
            json!({ "type": "evaluationResult", "resultID": "r-1", "result": "object string" }),
        ]))
        .await;

        // When an evaluation names a frame, an object, and a parameter the crate does not know
        let params = json!({
            "text": "typeof _self + ' ' + typeof big",
            "frameActor": "frame54",
            "selectedObjectActor": "obj57",
            "mapped": { "await": true },
        });
        let evaluation = debugger
            .thread()
            .evaluate_with(&params)
            .await
            .expect("evaluated");

        // Then the console got exactly those parameters
        let mut command = server.next_command().await;
        assert_eq!(command["to"], CONSOLE);
        assert_eq!(command["type"], "evaluateJSAsync");
        let sent = command.as_object_mut().expect("a request");
        sent.remove("to");
        sent.remove("type");
        assert_eq!(command, params);
        // And the result is the one with its resultID
        assert_eq!(evaluation.result, "object string");
    }

    /// The `longString` actor of `rdp/evaluation-result-long-string.json`.
    const LONG_JSON: &str = "server1.conn0.watcher22.process7//longstractor32";

    /// DBG-92: An object's long JSON text is read whole: its `longString` grip, then `substring`.
    #[tokio::test]
    async fn an_objects_long_json_is_read_whole() {
        // Given a console that answers JSON.stringify(_self) with the long string Firefox sent
        let whole = format!("{{\"s\":\"{}\",\"n\":1}}", "z".repeat(30_000));
        let mut overrides = captured_evaluation("rdp/evaluation-result-long-string.json");
        let substring = rdp_reply(LONG_JSON, json!({ "substring": whole }));
        overrides.push(((LONG_JSON, "substring"), vec![substring]));
        let (mut server, debugger) = attached(overrides).await;

        // When the object's JSON is asked, then its text read
        let evaluation = debugger
            .thread()
            .evaluate_on_object("obj29", "JSON.stringify(_self)")
            .await
            .expect("evaluated");
        let text = debugger.client().text_of(&evaluation.result).await;

        // Then the whole text is returned
        assert_eq!(text.expect("read"), Some(whole));
        // And it was asked of the grip's actor, from 0 to its length
        let evaluated = server.next_command_named("evaluateJSAsync").await;
        assert_eq!(evaluated["selectedObjectActor"], "obj29");
        let asked = server.next_command_named("substring").await;
        assert_eq!(asked["to"], LONG_JSON);
        assert_eq!(
            (&asked["start"], &asked["end"]),
            (&json!(0), &json!(30_014))
        );
    }

    /// DBG-93: An object the console does not hold leaves `_self` unbound: a `ReferenceError`, not an error.
    #[tokio::test]
    async fn an_object_the_console_does_not_hold_throws() {
        // Given a console that answers as Firefox does for an actor it does not hold
        let overrides = captured_evaluation("rdp/evaluation-result-no-self.json");
        let (_server, debugger) = attached(overrides).await;

        // When an expression is evaluated on it
        let evaluation = debugger
            .thread()
            .evaluate_on_object("server1.conn0.child9/obj999", "JSON.stringify(_self)")
            .await
            .expect("not an error");

        // Then the evaluation threw a ReferenceError, reported in its exception
        let exception = evaluation.exception.expect("an exception");
        assert_eq!(exception["class"], "ReferenceError");
        let message = &evaluation.raw["exceptionMessage"];
        assert_eq!(message, "ReferenceError: _self is not defined");
    }

    fn new_target(actor: &str, thread: &str, console: &str) -> Value {
        json!({
            "type": "target-available-form",
            "from": WATCHER,
            "target": { "actor": actor, "threadActor": thread, "consoleActor": console, "isTopLevelTarget": true },
        })
    }

    /// DBG-20: A navigation swaps the target, whether it is a reload or cross-origin.
    #[tokio::test]
    async fn cross_origin_navigation_swaps_target() {
        // Given an attached debugger with a breakpoint
        let (mut server, debugger) = attached(vec![]).await;
        debugger
            .set_breakpoint(&location(PAGE, 7, Some(10)), None)
            .await
            .expect("set");
        server.next_command().await;

        // When the target is destroyed and a new top-level one appears, with its source
        server.push(fixture("rdp/target-destroyed.json"));
        server.push(new_target("T2", "thread2", "console2"));
        server.push(sources_announced(
            "T2",
            json!([{ "actor": "source2", "url": PAGE }]),
        ));

        // Then the actors follow the new target
        eventually("the new thread actor", || {
            debugger.thread_actor() == "thread2"
        })
        .await;
        assert_eq!(debugger.console_actor(), "console2");
        // And only the new target's source is cached
        eventually("the new source", || {
            debugger
                .sources()
                .iter()
                .any(|source| source.actor == "source2")
        })
        .await;
        assert!(
            debugger
                .sources()
                .iter()
                .all(|source| source.actor != SOURCE)
        );
        // And no breakpoint was sent again: the breakpoint list keeps it
        server.assert_no_command(QUIET).await;
    }

    /// DBG-21: `detach` tolerates a closed tab.
    #[tokio::test]
    async fn detach_tolerates_closed_tab() {
        // Given a breakpoint, and a breakpoint list that is already gone
        let gone = rdp_reply(
            BP_LIST,
            json!({ "error": "noSuchActor", "message": "gone" }),
        );
        let (_server, debugger) = attached(vec![((BP_LIST, "removeBreakpoint"), vec![gone])]).await;
        debugger
            .set_breakpoint(&location(PAGE, 7, Some(10)), None)
            .await
            .expect("set");

        // Then detaching succeeds
        let result = debugger.detach().await;
        assert!(result.is_ok(), "{result:?}");
    }

    /// DBG-26: `detach` removes the breakpoints it set, then unwatches without waiting.
    #[tokio::test]
    async fn detach_removes_breakpoints_then_unwatches() {
        // Given two breakpoints
        let (mut server, debugger) = attached(vec![]).await;
        for line in [7, 8] {
            debugger
                .set_breakpoint(&location(PAGE, line, Some(2)), None)
                .await
                .expect("set");
            server.next_command().await;
        }

        // When the debugger detaches, against a server that never answers the unwatch requests
        timeout(Duration::from_millis(500), debugger.detach())
            .await
            .expect("detach must not wait for the one-way unwatch requests")
            .expect("detached");

        // Then both breakpoints were removed, and only then the watcher was unwatched
        let mut seen = Vec::new();
        for _ in 0..4 {
            let command = server.next_command().await;
            seen.push((
                command["to"].as_str().map(str::to_string),
                command["type"].as_str().map(str::to_string),
            ));
        }
        let expect = |to: &str, kind: &str| (Some(to.to_string()), Some(kind.to_string()));
        assert_eq!(
            seen,
            [
                expect(BP_LIST, "removeBreakpoint"),
                expect(BP_LIST, "removeBreakpoint"),
                expect(WATCHER, "unwatchResources"),
                expect(WATCHER, "unwatchTargets"),
            ]
        );
    }

    /// DBG-22: `frames` parses the frame list.
    #[tokio::test]
    async fn frames_parses_frame_list() {
        let frames = vec![rdp_reply(THREAD, fixture("rdp/frames.json"))];
        let (mut server, debugger) = attached(vec![((THREAD, "frames"), frames)]).await;
        let infos = debugger.frames(0, 10).await.expect("frames");
        let command = server.next_command().await;
        assert_eq!(
            (command["start"].as_u64(), command["count"].as_u64()),
            (Some(0), Some(10))
        );
        assert_eq!(infos.len(), 2);
        assert_eq!(infos[0].display_name.as_deref(), Some("f"));
        assert_eq!(
            infos[0].location.as_ref().map(|location| location.line),
            Some(8)
        );
    }

    fn positions(reply: Value) -> Vec<RdpOverride> {
        vec![(
            (SOURCE, "getBreakpointPositionsCompressed"),
            vec![rdp_reply(SOURCE, reply)],
        )]
    }

    /// DBG-23: `set_breakpoint` resolves the column from the source when none is given.
    #[tokio::test]
    async fn set_breakpoint_resolves_the_column() {
        // Given a cached source whose line 7 has its position at column 10
        let (mut server, debugger) =
            attached(positions(fixture("rdp/breakpoint-positions.json"))).await;

        // When a breakpoint is set on that line without a column
        debugger
            .set_breakpoint(&location(PAGE, 7, None), None)
            .await
            .expect("set");

        // Then the source was asked for the positions of that line
        let query = server.next_command().await;
        assert_eq!(
            (query["to"].as_str(), query["type"].as_str()),
            (Some(SOURCE), Some("getBreakpointPositionsCompressed"))
        );
        assert_eq!(
            query["query"],
            json!({ "start": { "line": 7, "column": 0 }, "end": { "line": 8, "column": 0 } })
        );
        // And the breakpoint list got the exact column
        let set = server.next_command().await;
        assert_eq!(
            set["location"],
            json!({ "sourceUrl": PAGE, "line": 7, "column": 10 })
        );
    }

    /// DBG-24: `set_breakpoint` without a column needs a loaded source.
    #[tokio::test]
    async fn set_breakpoint_without_column_needs_a_loaded_source() {
        // Given no cached source has the URL
        let (mut server, debugger) = attached(vec![]).await;

        // Then a breakpoint without a column fails naming the URL, and nothing is sent
        let error = failure(
            debugger
                .set_breakpoint(&location("https://x/later.js", 3, None), None)
                .await,
        );
        assert!(is_invalid_argument(&error), "{error:?}");
        assert!(error.to_string().contains("https://x/later.js"), "{error}");
        server.assert_no_command(QUIET).await;
        // And with a column it needs no source
        debugger
            .set_breakpoint(&location("https://x/later.js", 3, Some(0)), None)
            .await
            .expect("set");
        assert_eq!(server.next_command().await["type"], "setBreakpoint");
    }

    /// DBG-25: `set_breakpoint` on a line without code fails.
    #[tokio::test]
    async fn set_breakpoint_on_a_line_without_code_fails() {
        let (mut server, debugger) = attached(positions(json!({ "positions": {} }))).await;
        let error = failure(
            debugger
                .set_breakpoint(&location(PAGE, 3, None), None)
                .await,
        );
        assert!(is_invalid_argument(&error), "{error:?}");
        server
            .next_command_named("getBreakpointPositionsCompressed")
            .await;
        server.assert_no_command(QUIET).await;
        assert!(debugger.state.read().expect("lock").breakpoints.is_empty());
    }

    /// The second inline script of the page: same URL as the bootstrap source.
    const SECOND: &str = "server1.conn1.watcher2.process7//source19";

    /// A debugger whose cache holds two sources with the page's URL, answering
    /// line positions as the two inline scripts of the probe page did.
    async fn two_inline_scripts() -> (MockServer, Debugger) {
        let (server, debugger) = attached(vec![
            (
                (SOURCE, "getBreakpointPositionsCompressed"),
                vec![rdp_reply(
                    SOURCE,
                    fixture("rdp/breakpoint-positions-inline-none.json"),
                )],
            ),
            (
                (SECOND, "getBreakpointPositionsCompressed"),
                vec![rdp_reply(
                    SECOND,
                    fixture("rdp/breakpoint-positions-inline-second.json"),
                )],
            ),
        ])
        .await;
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": SECOND, "url": PAGE, "introductionType": "scriptElement" }]),
        ));
        eventually("the second inline script", || debugger.sources().len() == 2).await;
        (server, debugger)
    }

    /// DBG-55: `set_breakpoint_resolved` returns the column it bound.
    #[tokio::test]
    async fn set_breakpoint_resolved_returns_the_bound_column() {
        // Given a cached source whose line 7 breaks at column 10
        let (mut server, debugger) =
            attached(positions(fixture("rdp/breakpoint-positions.json"))).await;

        // When a breakpoint is set on that line without a column
        let bound = debugger
            .set_breakpoint_resolved(&location(PAGE, 7, None), None)
            .await
            .expect("set");

        // Then it says where it bound, and that a loaded source has the URL
        assert_eq!(
            bound,
            BoundBreakpoint {
                location: location(PAGE, 7, Some(10)),
                resolved: true,
            }
        );
        // And that column is the one the breakpoint list got
        let set = server.next_command_named("setBreakpoint").await;
        assert_eq!(set["location"]["column"], 10);
    }

    /// DBG-56: A line breakable only in a later source with the same URL is found there.
    #[tokio::test]
    async fn line_breakable_only_in_a_later_source_of_the_url() {
        // Given two inline scripts of the page, line 9 being in the second
        let (mut server, debugger) = two_inline_scripts().await;

        // When a breakpoint is set on line 9 without a column
        let bound = debugger
            .set_breakpoint_resolved(&location(PAGE, 9, None), None)
            .await
            .expect("set");

        // Then both sources were asked, in cache order
        for actor in [SOURCE, SECOND] {
            let query = server.next_command().await;
            assert_eq!(
                (query["to"].as_str(), query["type"].as_str()),
                (Some(actor), Some("getBreakpointPositionsCompressed"))
            );
        }
        // And the second source's column was sent and returned
        let set = server.next_command().await;
        assert_eq!(
            set["location"],
            json!({ "sourceUrl": PAGE, "line": 9, "column": 2 })
        );
        assert_eq!(bound.location, location(PAGE, 9, Some(2)));
        assert!(bound.resolved);
    }

    /// DBG-57: A caller's column needs no source, and the result says whether one is loaded.
    #[tokio::test]
    async fn callers_column_needs_no_source_and_reports_resolution() {
        let (mut server, debugger) = attached(vec![]).await;

        // When the URL is not loaded
        let later = location("https://x/later.js", 3, Some(0));
        let bound = debugger
            .set_breakpoint_resolved(&later, None)
            .await
            .expect("set");
        // Then the breakpoint is set as given, with no positions query, and not resolved
        assert_eq!(server.next_command().await["type"], "setBreakpoint");
        assert_eq!(
            bound,
            BoundBreakpoint {
                location: later,
                resolved: false,
            }
        );

        // When the URL is loaded
        let loaded = location(PAGE, 7, Some(10));
        let bound = debugger
            .set_breakpoint_resolved(&loaded, None)
            .await
            .expect("set");
        // Then it is resolved, still without a positions query
        assert_eq!(server.next_command().await["type"], "setBreakpoint");
        assert!(bound.resolved);
        assert_eq!(bound.location, loaded);
    }

    /// DBG-58: `remove_breakpoint` without a column finds the one bound in a later source.
    #[tokio::test]
    async fn remove_breakpoint_finds_the_one_bound_in_a_later_source() {
        // Given the line 9 breakpoint, bound in the second inline script
        let (mut server, debugger) = two_inline_scripts().await;
        debugger
            .set_breakpoint(&location(PAGE, 9, None), None)
            .await
            .expect("set");
        server.next_command_named("setBreakpoint").await;

        // When it is removed with the location the caller passed
        debugger
            .remove_breakpoint(&location(PAGE, 9, None))
            .await
            .expect("removed");

        // Then the remembered column goes out, with no new positions query
        let command = server.next_command().await;
        assert_eq!(command["type"], "removeBreakpoint");
        assert_eq!(command["location"]["column"], 2);
    }

    /// DBG-59: `breakable_column` reports `NotLoaded`, `At` and `Nowhere`.
    #[tokio::test]
    async fn breakable_column_reports_not_loaded_at_and_nowhere() {
        // Given the two inline scripts
        let (mut server, debugger) = two_inline_scripts().await;

        // Then an URL with no source is NotLoaded, and nothing is asked
        let none = debugger.breakable_column("https://x/later.js", 9).await;
        assert_eq!(none.expect("answered"), Breakable::NotLoaded);
        server.assert_no_command(QUIET).await;
        // And line 9 breaks in the second script
        let at = debugger.breakable_column(PAGE, 9).await;
        assert_eq!(at.expect("answered"), Breakable::At(2));

        // And a line no source can break on is Nowhere
        let (_server, debugger) = attached(positions(json!({ "positions": {} }))).await;
        let nowhere = debugger.breakable_column(PAGE, 3).await;
        assert_eq!(nowhere.expect("answered"), Breakable::Nowhere);
    }

    /// The third tab of `rdp/listTabs-two-tabs.json` (browserId 12) in BiDi.
    const CONTEXT: &str = "dcd31f9a-26fa-449e-bad3-efcdcbb7980d";

    /// DBG-60: `attach_to_context` attaches to the descriptor of the context without activating it.
    #[tokio::test]
    async fn attach_to_context_attaches_to_its_descriptor() {
        // Given a Firefox whose lookup says the context is in the tab with browserId 12,
        // and an RDP client only: no BiDi connection exists to activate anything with
        let lookup = rdp_lookup_answers(fixture("rdp/browser-id-lookup.json"));
        let mut server = MockServer::start_rdp(rdp_firefox_like(rdp_context_lookup(lookup))).await;
        let client = client_for(&server, TIMEOUT).await;

        // When the debugger attaches to the context
        let debugger = Debugger::attach_to_context(&client, CONTEXT)
            .await
            .expect("attach");

        // Then the watcher was asked of that tab's descriptor, not of the selected one
        let get_watcher = server.next_command_named("getWatcher").await;
        assert_eq!(get_watcher["to"], "server1.conn0.tabDescriptor3");
        assert_eq!(debugger.thread_actor(), THREAD);
    }

    /// DBG-61: `attach_to_context` with a context no tab shows fails before attaching.
    #[tokio::test]
    async fn attach_to_context_without_a_tab_fails_before_attaching() {
        // Given a lookup that finds no tab
        let lookup = rdp_lookup_answers(fixture("rdp/browser-id-lookup-null.json"));
        let mut server = MockServer::start_rdp(rdp_firefox_like(rdp_context_lookup(lookup))).await;
        let client = client_for(&server, TIMEOUT).await;

        // Then attaching fails with no such frame, naming the context
        let error = failure(Debugger::attach_to_context(&client, "gone-context").await);
        assert!(
            matches!(&error, BidiError::ProtocolError { error, message, .. }
                if error == "no such frame" && message.contains("gone-context")),
            "{error:?}"
        );
        // And no watcher was asked for
        for _ in 0..3 {
            assert_ne!(server.next_command().await["type"], "getWatcher");
        }
        server.assert_no_command(QUIET).await;
    }

    /// DBG-62: Real Firefox: every context of two windows maps to its own tab.
    #[tokio::test]
    #[ignore = "needs a running Firefox on :9222 and :6000 (tests/firefox.sh start)"]
    async fn real_firefox_maps_every_context_to_its_tab() {
        let limit = Duration::from_secs(5);
        let browser = crate::browser::BrowserClient::connect("127.0.0.1:9222", limit)
            .await
            .expect("BiDi connect");
        let rdp = RdpClient::connect("127.0.0.1:6000", limit)
            .await
            .expect("RDP connect");

        // Given three tabs in two windows, two of them on the same page
        let page = "https://example.com/";
        let first = browser.new_tab(page).await.expect("tab");
        let second = browser.new_tab(page).await.expect("tab");
        let window = browser
            .client()
            .send_raw_command("browsingContext.create", json!({ "type": "window" }))
            .await
            .expect("window");
        let third = window
            .result_str("context")
            .expect("window context")
            .to_string();
        let third = browser.attach(&third).await.expect("attach");
        third
            .navigate(page, crate::browser::ReadinessState::Complete)
            .await
            .expect("navigate");
        let tabs = [first, second, third];

        // When each context marks its page with its own id, and each is read back through RDP
        let mut seen = Vec::new();
        for tab in &tabs {
            let id = tab.context_id();
            let mark = json!({ "expression": format!("window.name = {id:?}"),
                "target": tab.script_target(), "awaitPromise": false });
            tab.send_raw_command("script.evaluate", mark)
                .await
                .expect("marked");
            let debugger = Debugger::attach_to_context(&rdp, id).await.expect("attach");
            let name = debugger.evaluate("window.name").await.expect("evaluated");
            seen.push((id.to_string(), name.result));
            let _ = debugger.detach().await;
        }

        // Then every page carried its own context id
        for tab in tabs {
            let _ = tab.close().await;
        }
        let _ = browser.end().await;
        for (id, name) in seen {
            assert_eq!(name, json!(id));
        }
    }

    /// DBG-27: The source cache skips `debugger eval` sources and sources of other targets.
    #[tokio::test]
    async fn source_cache_follows_the_target() {
        // Given an attached debugger
        let (server, debugger) = attached(vec![]).await;

        // When an evaluation source, a source of another target and a real one are announced
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "eval1", "url": null, "introductionType": "debugger eval" }]),
        ));
        server.push(sources_announced(
            "otherTarget",
            json!([{ "actor": "foreign", "url": "https://y/" }]),
        ));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "real", "url": "https://x/app.js" }]),
        ));

        // Then only the real one joins the cache
        eventually("the real source", || {
            debugger
                .sources()
                .iter()
                .any(|source| source.actor == "real")
        })
        .await;
        let actors: Vec<String> = debugger
            .sources()
            .into_iter()
            .map(|source| source.actor)
            .collect();
        assert_eq!(actors, [SOURCE, "real"]);
    }

    /// DBG-28: `find_in_sources` locates the needle.
    #[tokio::test]
    async fn find_in_sources_locates_the_needle() {
        let text = rdp_reply(SOURCE, json!({ "source": "a\nbb\n  needle();" }));
        let (_server, debugger) = attached(vec![((SOURCE, "source"), vec![text])]).await;
        let (source, at) = debugger
            .find_in_sources("needle")
            .await
            .expect("searched")
            .expect("found");
        assert_eq!(source.actor, SOURCE);
        // The line of the needle, with no column: where the needle starts is not
        // necessarily a position Firefox can break at.
        assert_eq!(at, location(PAGE, 3, None));
        assert!(
            debugger
                .find_in_sources("absent")
                .await
                .expect("searched")
                .is_none()
        );
    }

    /// DBG-29: `frame_environment` returns the environment as sent.
    #[tokio::test]
    async fn frame_environment_returns_the_environment() {
        let environment = rdp_reply(
            "frame5",
            json!({ "actor": "env1", "bindings": { "variables": {} } }),
        );
        let (mut server, debugger) =
            attached(vec![(("frame5", "getEnvironment"), vec![environment])]).await;
        let reply = debugger
            .frame_environment("frame5")
            .await
            .expect("environment");
        assert_eq!(reply["actor"], "env1");
        assert_eq!(server.next_command().await["type"], "getEnvironment");
    }

    /// DBG-35: `on_thread_state` only yields this target's thread states.
    #[tokio::test]
    async fn on_thread_state_only_yields_this_target() {
        // Given a filter on the thread states
        let (server, debugger) = attached(vec![]).await;
        let mut states = debugger.on_thread_state();

        // When another target pauses, this target announces a source, and this target pauses
        server.push(rdp_reply(
            "otherTarget",
            fixture("rdp/resources-thread-state-paused.json"),
        ));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "s2", "url": "u" }]),
        ));
        server.push(rdp_reply(
            TARGET,
            fixture("rdp/resources-thread-state-paused.json"),
        ));

        // Then the first packet yielded is this target's pause
        let packet = timeout(WAIT, states.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag");
        assert_eq!(packet.from.as_deref(), Some(TARGET));
        assert!(matches!(
            parse_thread_states(&packet).as_slice(),
            [ThreadState::Paused { .. }]
        ));
    }

    /// DBG-37: Iframes and targets of other watchers do not replace the target.
    #[tokio::test]
    async fn iframes_and_other_watchers_do_not_swap_the_target() {
        // Given an attached debugger
        let (server, debugger) = attached(vec![]).await;

        // When an iframe of this tab and the top-level target of another tab appear
        let mut iframe = new_target("F1", "threadF", "consoleF");
        iframe["target"]["isTopLevelTarget"] = json!(false);
        let mut foreign = new_target("T9", "thread9", "console9");
        foreign["from"] = json!("otherWatcher");
        server.push(iframe);
        server.push(foreign);
        // And then a source of the current target, which marks the point they were processed
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));

        // Then the target is still the same, with its sources
        eventually("the sentinel", || {
            debugger
                .sources()
                .iter()
                .any(|source| source.actor == "sentinel")
        })
        .await;
        assert_eq!(debugger.thread_actor(), THREAD);
        assert_eq!(debugger.sources().len(), 2);
    }

    /// DBG-38: Without a column, the first position of the line is taken.
    #[tokio::test]
    async fn set_breakpoint_takes_the_first_position_of_the_line() {
        let reply = json!({ "positions": { "7": [24, 10], "8": [2] } });
        let (mut server, debugger) = attached(positions(reply)).await;
        debugger
            .set_breakpoint(&location(PAGE, 7, None), None)
            .await
            .expect("set");
        let set = server.next_command_named("setBreakpoint").await;
        assert_eq!(set["location"]["column"], 10);
    }

    /// DBG-39: `remove_breakpoint` without a column reuses the column it was set with.
    #[tokio::test]
    async fn remove_breakpoint_reuses_the_resolved_column() {
        // Given a breakpoint set without a column, resolved to column 10
        let (mut server, debugger) =
            attached(positions(fixture("rdp/breakpoint-positions.json"))).await;
        debugger
            .set_breakpoint(&location(PAGE, 7, None), None)
            .await
            .expect("set");
        server.next_command_named("setBreakpoint").await;

        // When it is removed without a column either
        debugger
            .remove_breakpoint(&location(PAGE, 7, None))
            .await
            .expect("removed");

        // Then the same location goes out, without asking the source again
        let command = server.next_command().await;
        assert_eq!(command["type"], "removeBreakpoint");
        assert_eq!(command["location"]["column"], 10);
    }

    /// DBG-40: `find_in_sources` skips a source whose actor is gone.
    #[tokio::test]
    async fn find_in_sources_skips_a_dead_source() {
        // Given a first source whose actor is gone and a second one with the needle
        let gone = rdp_reply(SOURCE, json!({ "error": "noSuchActor", "message": "gone" }));
        let text = rdp_reply("s2", json!({ "source": "needle();" }));
        let (server, debugger) = attached(vec![
            ((SOURCE, "source"), vec![gone]),
            (("s2", "source"), vec![text]),
        ])
        .await;
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "s2", "url": "https://x/app.js" }]),
        ));
        eventually("the second source", || debugger.sources().len() == 2).await;

        // Then the search goes on to the second
        let (source, _) = debugger
            .find_in_sources("needle")
            .await
            .expect("searched")
            .expect("found");
        assert_eq!(source.actor, "s2");
    }

    /// DBG-41: A source announced twice is cached once.
    #[tokio::test]
    async fn a_source_announced_twice_is_cached_once() {
        let (server, debugger) = attached(vec![]).await;
        let source = json!([{ "actor": SOURCE, "url": PAGE }]);
        server.push(sources_announced(TARGET, source));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));
        eventually("the sentinel", || {
            debugger
                .sources()
                .iter()
                .any(|source| source.actor == "sentinel")
        })
        .await;
        assert_eq!(debugger.sources().len(), 2);
    }

    /// The background task's handle, to stop it or watch it end.
    fn follower_of(debugger: &Debugger) -> AbortHandle {
        debugger.follower.0.clone()
    }

    /// DBG-43: `on_thread_state` follows a target switch by itself.
    #[tokio::test]
    async fn on_thread_state_follows_a_target_switch_by_itself() {
        // Given a filter on the thread states, and a background task that is not
        // keeping up (stopped here, so only the filter can learn of the switch)
        let (server, debugger) = attached(vec![]).await;
        let mut states = debugger.on_thread_state();
        follower_of(&debugger).abort();

        // When the tab reloads and the new target pauses at once
        server.push(new_target("T2", "thread2", "console2"));
        server.push(rdp_reply(
            "T2",
            fixture("rdp/resources-thread-state-paused.json"),
        ));

        // Then the pause of the new target is yielded, not dropped
        let packet = timeout(WAIT, states.next())
            .await
            .expect("the pause must not be dropped")
            .expect("open")
            .expect("no lag");
        assert_eq!(packet.from.as_deref(), Some("T2"));
        // And resuming it would go to the new thread
        assert_eq!(debugger.thread_actor(), "thread2");
    }

    /// DBG-47: A filter applying a target switch the task already applied keeps the sources.
    #[tokio::test]
    async fn a_target_switch_is_applied_once() {
        // Given a filter, and a switch the background task has already applied with its source
        let (server, debugger) = attached(vec![]).await;
        let mut states = debugger.on_thread_state();
        server.push(new_target("T2", "thread2", "console2"));
        server.push(sources_announced(
            "T2",
            json!([{ "actor": "s2", "url": "u" }]),
        ));
        eventually("the new source", || {
            debugger.sources().iter().any(|source| source.actor == "s2")
        })
        .await;

        // When the filter reaches the same switch and a pause behind it
        server.push(rdp_reply(
            "T2",
            fixture("rdp/resources-thread-state-paused.json"),
        ));
        timeout(WAIT, states.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag");

        // Then the source the task cached is still there
        assert!(debugger.sources().iter().any(|source| source.actor == "s2"));
    }

    /// DBG-44: Dropping every clone stops the background task.
    #[tokio::test]
    async fn dropping_every_clone_stops_the_background_task() {
        // Given a debugger on a connection that stays open (the leak case)
        let (_server, debugger) = attached(vec![]).await;
        let _connection = debugger.client().clone();
        let follower = follower_of(&debugger);
        let clone = debugger.clone();
        drop(debugger);
        assert!(!follower.is_finished(), "a clone is still alive");
        drop(clone);
        eventually("the background task to stop", || follower.is_finished()).await;
    }

    /// DBG-46: A failed attach stops watching the targets.
    #[tokio::test]
    async fn failed_attach_stops_watching_targets() {
        let silent_targets = vec![(
            (WATCHER, "watchTargets"),
            vec![rdp_reply(WATCHER, json!({}))],
        )];
        let mut server = MockServer::start_rdp(rdp_firefox_like(silent_targets)).await;
        let client = client_for(&server, Duration::from_millis(300)).await;
        let _ = failure(Debugger::attach_selected(&client).await);
        let unwatch = server.next_command_named("unwatchTargets").await;
        assert_eq!(unwatch["to"], WATCHER);
    }

    /// DBG-36: `on_sources` only yields this target's source announcements.
    #[tokio::test]
    async fn on_sources_only_yields_this_target() {
        let (server, debugger) = attached(vec![]).await;
        let mut sources = debugger.on_sources();
        server.push(sources_announced(
            "otherTarget",
            json!([{ "actor": "foreign", "url": "y" }]),
        ));
        server.push(rdp_reply(
            TARGET,
            fixture("rdp/resources-thread-state-paused.json"),
        ));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "s2", "url": "u" }]),
        ));
        let packet = timeout(WAIT, sources.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag");
        assert_eq!(parse_sources(&packet)[0].actor, "s2");
    }

    /// DBG-48: `watch_resources` sends watchResources for new types and deduplicates.
    #[tokio::test]
    async fn watch_resources_sends_only_new_types_and_deduplicates() {
        // Given an attached debugger
        let (mut server, debugger) = attached(vec![]).await;

        // When watching new resource types
        debugger
            .watch_resources(&["websocket", "error-message"])
            .await
            .expect("watch");

        // Then watchResources went out with exactly those types
        let command = server.next_command().await;
        assert_eq!(command["to"], WATCHER);
        assert_eq!(command["type"], "watchResources");
        assert_eq!(
            command["resourceTypes"],
            json!(["websocket", "error-message"])
        );

        // And a second call with an already watched type sends nothing
        debugger
            .watch_resources(&["websocket"])
            .await
            .expect("second call");
        server.assert_no_command(QUIET).await;

        // And watching the debugger's built-in types sends nothing
        debugger
            .watch_resources(&["source", "thread-state"])
            .await
            .expect("builtin types");
        server.assert_no_command(QUIET).await;
    }

    /// DBG-49: `on_resource` only yields packets from the current target.
    #[tokio::test]
    async fn on_resource_only_yields_this_target() {
        // Given a filter on websocket resources
        let (server, debugger) = attached(vec![]).await;
        let mut ws_stream = debugger.on_resource("websocket");

        // When another target emits a websocket frame and the current target emits one
        let other = rdp_reply("otherTarget", fixture("rdp/resources-websocket.json"));
        let current = rdp_reply(TARGET, fixture("rdp/resources-websocket.json"));
        server.push(other);
        server.push(current);

        // Then only the current target's packet is yielded
        let packet = timeout(WAIT, ws_stream.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag");
        assert_eq!(packet.from.as_deref(), Some(TARGET));
        let frames = parse_resources(&packet, "websocket");
        assert!(!frames.is_empty());
        assert_eq!(frames[0]["wsMessageType"], "webSocketOpened");
    }

    /// DBG-50: `on_resource` follows a target switch immediately.
    #[tokio::test]
    async fn on_resource_follows_target_switch_immediately() {
        // Given a filter on error messages, with background task aborted
        let (server, debugger) = attached(vec![]).await;
        let mut errors = debugger.on_resource("error-message");
        follower_of(&debugger).abort();

        // When a target switch happens followed immediately by the new target's error
        server.push(new_target("T2", "thread2", "console2"));
        server.push(rdp_reply("T2", fixture("rdp/resources-error-message.json")));

        // Then the new target's packet is yielded
        let packet = timeout(WAIT, errors.next())
            .await
            .expect("packet on switch")
            .expect("open")
            .expect("no lag");
        assert_eq!(packet.from.as_deref(), Some("T2"));
        let msgs = parse_resources(&packet, "error-message");
        assert_eq!(msgs.len(), 2);
    }

    /// DBG-51: `detach` unwatches every watched type.
    #[tokio::test]
    async fn detach_unwatches_every_watched_type() {
        // Given an attached debugger watching extra resources
        let (mut server, debugger) = attached(vec![]).await;
        debugger
            .watch_resources(&["websocket", "css-message"])
            .await
            .expect("watch");
        server.next_command().await;

        // When detaching
        timeout(Duration::from_millis(500), debugger.detach())
            .await
            .expect("detach timeout")
            .expect("detached");

        // Then unwatchResources covered built-in and extra types before unwatchTargets
        let unwatch_res = server.next_command().await;
        assert_eq!(unwatch_res["to"], WATCHER);
        assert_eq!(unwatch_res["type"], "unwatchResources");
        assert_eq!(
            unwatch_res["resourceTypes"],
            json!(["source", "thread-state", "websocket", "css-message"])
        );
        let unwatch_targets = server.next_command().await;
        assert_eq!(unwatch_targets["to"], WATCHER);
        assert_eq!(unwatch_targets["type"], "unwatchTargets");
    }

    /// DBG-52: `unwatch_resources` sends extra types only.
    #[tokio::test]
    async fn unwatch_resources_sends_extra_types_only() {
        // Given an attached debugger watching websocket
        let (mut server, debugger) = attached(vec![]).await;
        debugger
            .watch_resources(&["websocket"])
            .await
            .expect("watch");
        server.next_command().await;

        // When unwatching websocket and a built-in type
        debugger
            .unwatch_resources(&["websocket", "source"])
            .expect("unwatch");

        // Then only websocket went out in unwatchResources
        let command = server.next_command().await;
        assert_eq!(command["to"], WATCHER);
        assert_eq!(command["type"], "unwatchResources");
        assert_eq!(command["resourceTypes"], json!(["websocket"]));

        // And unwatching when nothing extra is active sends nothing
        debugger
            .unwatch_resources(&["websocket", "source"])
            .expect("noop");
        server.assert_no_command(QUIET).await;
    }

    /// DBG-53: `watched_resources` reflects state across clones.
    #[tokio::test]
    async fn watched_resources_reflects_state_across_clones() {
        // Given an attached debugger and a clone
        let (mut server, debugger) = attached(vec![]).await;
        let clone = debugger.clone();

        // Then initial state lists built-in types
        assert_eq!(debugger.watched_resources(), ["source", "thread-state"]);
        assert_eq!(clone.watched_resources(), ["source", "thread-state"]);

        // When watching an extra type on clone 1
        debugger
            .watch_resources(&["websocket"])
            .await
            .expect("watch");
        server.next_command().await;

        // Then both clones list it
        assert_eq!(
            debugger.watched_resources(),
            ["source", "thread-state", "websocket"]
        );
        assert_eq!(
            clone.watched_resources(),
            ["source", "thread-state", "websocket"]
        );

        // When clone 2 unwatches it
        clone.unwatch_resources(&["websocket"]).expect("unwatch");
        server.next_command().await;

        // Then both clones no longer list it
        assert_eq!(debugger.watched_resources(), ["source", "thread-state"]);
        assert_eq!(clone.watched_resources(), ["source", "thread-state"]);
    }

    async fn accept_one_ws(listener: tokio::net::TcpListener) {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        let _ = ws.next().await;
    }

    /// Real Firefox: a page opening a WebSocket yields websocket resources through `on_resource`.
    #[tokio::test]
    #[ignore = "needs a running Firefox on :9222 and :6000 (tests/firefox.sh start)"]
    async fn real_firefox_watches_websocket_resources() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("port").port();
        tokio::spawn(accept_one_ws(listener));

        let browser =
            crate::browser::BrowserClient::connect("127.0.0.1:9222", Duration::from_secs(2))
                .await
                .expect("BiDi connect");
        let rdp = RdpClient::connect("127.0.0.1:6000", Duration::from_secs(2))
            .await
            .expect("RDP connect");

        let tab = browser.new_tab("about:blank").await.expect("tab");
        tab.activate().await.expect("activate");
        let debugger = Debugger::attach_selected(&rdp).await.expect("attach");
        debugger
            .watch_resources(&["websocket"])
            .await
            .expect("watch");
        let mut ws_events = debugger.on_resource("websocket");

        let script = format!("new WebSocket('ws://127.0.0.1:{port}/');");
        let _ = tab
            .send_raw_command(
                "script.evaluate",
                json!({
                    "expression": script,
                    "target": { "context": tab.context_id() },
                    "awaitPromise": false,
                }),
            )
            .await;

        let packet = timeout(Duration::from_secs(3), ws_events.next())
            .await
            .expect("packet")
            .expect("open")
            .expect("no lag");
        assert!(!parse_resources(&packet, "websocket").is_empty());

        let _ = debugger.detach().await;
        let _ = tab.close().await;
        let _ = browser.end().await;
    }

    // The captured iframe of another origin (`rdp/frame-*.json`).
    const FRAME: &str = "server1.conn1.watcher3.process12//windowGlobalTarget2";
    const FRAME_THREAD: &str = "server1.conn1.watcher3.process12//thread1";
    const FRAME_CONSOLE: &str = "server1.conn1.watcher3.process12//consoleActor3";
    const FRAME_SOURCE: &str = "server1.conn1.watcher3.process12//source18";
    const FRAME_SCRIPT: &str = "http://localhost:8765/r3/inner.js";

    /// A captured packet of the tab's watcher, sent by the mock's watcher.
    fn from_watcher(name: &str) -> Value {
        let mut packet = fixture(name);
        packet["from"] = json!(WATCHER);
        packet
    }

    /// An attached debugger whose tab has the captured iframe of another
    /// origin, its `inner.js` source announced.
    async fn with_a_frame(overrides: Vec<RdpOverride>) -> (MockServer, Debugger) {
        let (server, debugger) = attached(overrides).await;
        server.push(from_watcher("rdp/frame-target-available.json"));
        server.push(fixture("rdp/frame-resources-sources.json"));
        eventually("the frame's source", || {
            !debugger.frame_sources(FRAME).is_empty()
        })
        .await;
        (server, debugger)
    }

    /// DBG-63: An iframe of another origin is tracked as a frame target with
    /// its own sources, apart from the tab's; it goes once destroyed.
    #[tokio::test]
    async fn frames_of_another_origin_are_tracked() {
        // Given a tab whose iframe of another origin announced its target and source
        let (server, debugger) = with_a_frame(vec![]).await;

        // Then the frame is known with its actors, context and URL
        let expected = FrameTarget {
            actor: FRAME.to_string(),
            thread_actor: FRAME_THREAD.to_string(),
            console_actor: FRAME_CONSOLE.to_string(),
            browsing_context_id: Some(23_622_320_129),
            url: Some("http://localhost:8765/r3/xotimer-inner.html".to_string()),
        };
        assert_eq!(debugger.frame_targets(), [expected]);
        // And its source is its own, not the tab's, whose target did not change
        let sources = debugger.frame_sources(FRAME);
        assert_eq!(sources[0].url.as_deref(), Some(FRAME_SCRIPT));
        assert!(
            debugger
                .sources()
                .iter()
                .all(|s| s.url.as_deref() != Some(FRAME_SCRIPT))
        );
        assert_eq!(debugger.thread_actor(), THREAD);

        // When the frame's target is destroyed
        let mut destroyed = from_watcher("rdp/frame-target-destroyed.json");
        destroyed["target"]["actor"] = json!(FRAME);
        server.push(destroyed);

        // Then the frame and its sources are gone
        eventually("the frame gone", || debugger.frame_targets().is_empty()).await;
        assert!(debugger.frame_sources(FRAME).is_empty());
    }

    /// DBG-64: A column-less breakpoint resolves in a frame's source too: the
    /// watcher's breakpoint list covers the frames.
    #[tokio::test]
    async fn breakpoints_resolve_in_frame_sources() {
        // Given a frame whose inner.js breaks at line 2, column 16
        let reply = rdp_reply(FRAME_SOURCE, json!({ "positions": { "2": [16] } }));
        let overrides = vec![(
            (FRAME_SOURCE, "getBreakpointPositionsCompressed"),
            vec![reply],
        )];
        let (mut server, debugger) = with_a_frame(overrides).await;

        // When a breakpoint is set on that line without a column
        let bound = debugger
            .set_breakpoint_resolved(&location(FRAME_SCRIPT, 2, None), None)
            .await
            .expect("set");

        // Then it binds at the frame source's column, through the breakpoint list
        assert_eq!(bound.location.column, Some(16));
        assert!(bound.resolved);
        let command = server.next_command_named("setBreakpoint").await;
        assert_eq!(command["to"], BP_LIST);
        assert_eq!(command["location"]["column"], 16);
    }

    /// DBG-65: `on_any_thread_state` yields the thread states of the tab's
    /// frames too, not those of other watchers' targets.
    #[tokio::test]
    async fn any_thread_state_includes_the_frames() {
        // Given a tab with a frame, and a filter on any of its thread states
        let (server, debugger) = with_a_frame(vec![]).await;
        let mut states = debugger.on_any_thread_state();

        // When another target pauses, then the frame does
        server.push(rdp_reply(
            "otherTarget",
            fixture("rdp/resources-thread-state-paused.json"),
        ));
        server.push(fixture("rdp/frame-resources-thread-state-paused.json"));

        // Then the first packet yielded is the frame's pause
        let packet = timeout(WAIT, states.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag");
        assert_eq!(packet.from.as_deref(), Some(FRAME));
        assert!(matches!(
            parse_thread_states(&packet).as_slice(),
            [ThreadState::Paused { .. }]
        ));
    }

    /// DBG-66: The thread of a frame resumes, steps and evaluates in that
    /// frame; the tab's own thread is reached the same way.
    #[tokio::test]
    async fn frame_threads_act_in_their_frame() {
        // Given a frame whose console answers an evaluation
        let replies = vec![
            rdp_reply(FRAME_CONSOLE, json!({ "resultID": "r-1" })),
            rdp_reply(
                FRAME_CONSOLE,
                json!({ "type": "evaluationResult", "resultID": "r-1", "result": 40 }),
            ),
        ];
        let overrides = vec![((FRAME_CONSOLE, "evaluateJSAsync"), replies)];
        let (mut server, debugger) = with_a_frame(overrides).await;
        let thread = debugger.thread_of(FRAME).expect("the frame's thread");

        // When it resumes, steps and evaluates in a paused frame
        thread.resume().await.expect("resume");
        thread.step_over().await.expect("next");
        let evaluation = thread
            .evaluate_on_frame("frame21", "twice")
            .await
            .expect("evaluated");

        // Then each request went to the frame's thread or console
        for limit in [Value::Null, json!({ "type": "next" })] {
            let command = server.next_command().await;
            assert_eq!(
                (command["to"].as_str(), command["type"].as_str()),
                (Some(FRAME_THREAD), Some("resume"))
            );
            assert_eq!(command.get("resumeLimit"), Some(&limit));
        }
        let command = server.next_command().await;
        assert_eq!(command["to"], FRAME_CONSOLE);
        assert_eq!(command["frameActor"], "frame21");
        assert_eq!(evaluation.result, 40);
        // And the tab's thread is its target's; an unknown target has none
        assert_eq!(
            debugger.thread_of(TARGET).expect("tab").thread_actor(),
            THREAD
        );
        assert!(debugger.thread_of("gone").is_none());
    }

    // The captured service worker (`rdp/sw-*.json`).
    const WORKER: &str = "server1.conn3.watcher184.process26//workerTarget1/workerTarget5";
    const WORKER_THREAD: &str = "server1.conn3.watcher184.process26//workerTarget1/thread1";
    const WORKER_CONSOLE: &str = "server1.conn3.watcher184.process26//workerTarget1/console2";
    const WORKER_SOURCE: &str = "server1.conn3.watcher184.process26//workerTarget1/source6";
    const WORKER_SCRIPT: &str = "http://127.0.0.1:36631/sw/sw.js";

    /// An attached debugger watching the tab's service workers, the captured
    /// one announced with its `sw.js` source (the mock does it, after the
    /// reply, as Firefox does).
    async fn with_a_service_worker(overrides: Vec<RdpOverride>) -> (MockServer, Debugger) {
        let (mut server, debugger) = attached(overrides).await;
        debugger.watch_service_workers().await.expect("watch");
        server.next_command_named("watchTargets").await;
        eventually("the worker's source", || {
            debugger
                .every_source()
                .iter()
                .any(|source| source.actor == WORKER_SOURCE)
        })
        .await;
        (server, debugger)
    }

    /// The next packet of `filter`, failing the test after 2 s.
    async fn next_packet(filter: &mut EventFilter<RdpPacket>) -> RdpPacket {
        timeout(WAIT, filter.next())
            .await
            .expect("a packet")
            .expect("open")
            .expect("no lag")
    }

    /// The captured worker's console messages, sent by `from`.
    fn worker_console_from(from: &str) -> Value {
        rdp_reply(from, fixture("rdp/sw-resources-console-message.json"))
    }

    /// DBG-67: `watch_service_workers` asks the watcher for service worker targets, once.
    #[tokio::test]
    async fn watch_service_workers_asks_the_watcher_once() {
        // Given an attached debugger
        let (mut server, debugger) = attached(vec![]).await;

        // When it watches the tab's service workers, twice
        debugger.watch_service_workers().await.expect("watch");
        debugger.watch_service_workers().await.expect("again");

        // Then the watcher was asked once, for service_worker targets
        let command = server.next_command().await;
        assert_eq!(
            (command["to"].as_str(), command["type"].as_str()),
            (Some(WATCHER), Some("watchTargets"))
        );
        assert_eq!(command["targetType"], "service_worker");
        server.assert_no_command(QUIET).await;
    }

    /// DBG-68: A service worker is followed from its announcement to its end,
    /// apart from the tab's frames; a restart comes under a new target actor.
    #[tokio::test]
    async fn service_workers_are_followed_while_alive() {
        // Given a debugger following the captured service worker
        let (server, debugger) = with_a_service_worker(vec![]).await;

        // Then it is known with its actors, id and script
        let expected = WorkerTarget {
            actor: WORKER.to_string(),
            thread_actor: WORKER_THREAD.to_string(),
            console_actor: WORKER_CONSOLE.to_string(),
            target_type: "service_worker".to_string(),
            id: Some("d3aa6c32-5908-4563-a36a-d9c7040684f7".to_string()),
            url: Some(WORKER_SCRIPT.to_string()),
        };
        assert_eq!(debugger.service_worker_targets(), [expected]);
        // And its source is its own
        let sources = debugger.service_worker_sources(WORKER);
        assert_eq!(sources[0].url.as_deref(), Some(WORKER_SCRIPT));
        // And it is neither a frame nor the tab's target
        assert!(debugger.frame_targets().is_empty());
        assert!(debugger.frame_sources(WORKER).is_empty());
        assert_eq!(debugger.thread_actor(), THREAD);

        // When Firefox stops it
        server.push(from_watcher("rdp/sw-target-destroyed.json"));
        // Then it is gone
        eventually("the worker gone", || {
            debugger.service_worker_targets().is_empty()
        })
        .await;

        // When Firefox starts it again, under a new target actor
        let mut restarted = from_watcher("rdp/sw-target-available.json");
        restarted["target"]["actor"] = json!("W2");
        server.push(restarted);
        // Then the new target is followed
        eventually("the restarted worker", || {
            debugger
                .service_worker_targets()
                .iter()
                .any(|w| w.actor == "W2")
        })
        .await;
    }

    /// DBG-69: Service worker targets are not followed unless watched.
    #[tokio::test]
    async fn service_workers_are_ignored_unless_watched() {
        // Given an attached debugger that does not watch service workers
        let (server, debugger) = attached(vec![]).await;

        // When a service worker is announced, then a source of the current target, which marks the point
        server.push(from_watcher("rdp/sw-target-available.json"));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));

        // Then no worker is followed
        eventually("the sentinel", || {
            debugger.sources().iter().any(|s| s.actor == "sentinel")
        })
        .await;
        assert!(debugger.service_worker_targets().is_empty());
    }

    /// DBG-70: `on_service_worker_resource` only yields the service workers' packets.
    #[tokio::test]
    async fn on_service_worker_resource_yields_only_the_workers() {
        // Given a debugger following a service worker, and a filter on its console messages
        let (server, debugger) = with_a_service_worker(vec![]).await;
        let mut console = debugger.on_service_worker_resource("console-message");

        // When the tab's document logs, then the worker does
        server.push(worker_console_from(TARGET));
        server.push(fixture("rdp/sw-resources-console-message.json"));

        // Then the first packet yielded is the worker's, its console.error included
        let packet = next_packet(&mut console).await;
        assert_eq!(packet.from.as_deref(), Some(WORKER));
        let messages = parse_resources(&packet, "console-message");
        assert_eq!(messages[1]["level"], "error");
        assert_eq!(messages[1]["arguments"], json!(["sw console error"]));
    }

    /// DBG-71: A restarted service worker's first message is not dropped, and
    /// `on_any_resource` yields it too.
    #[tokio::test]
    async fn a_restarted_service_workers_first_message_is_not_dropped() {
        // Given filters on the workers' and on any target's console messages,
        // and a background task that is not keeping up
        let (server, debugger) = with_a_service_worker(vec![]).await;
        let mut workers = debugger.on_service_worker_resource("console-message");
        let mut any = debugger.on_any_resource("console-message");
        follower_of(&debugger).abort();

        // When Firefox starts the worker again under a new actor, which logs at once
        let mut restarted = from_watcher("rdp/sw-target-available.json");
        restarted["target"]["actor"] = json!("W2");
        server.push(restarted);
        server.push(worker_console_from("W2"));

        // Then both filters yield its message
        for filter in [&mut workers, &mut any] {
            assert_eq!(next_packet(filter).await.from.as_deref(), Some("W2"));
        }
    }

    /// DBG-72: `on_resource` leaves the service workers out.
    #[tokio::test]
    async fn on_resource_leaves_the_service_workers_out() {
        // Given a debugger following a service worker, and a filter on the tab's console messages
        let (server, debugger) = with_a_service_worker(vec![]).await;
        let mut tab = debugger.on_resource("console-message");

        // When the worker logs, then the tab's document does
        server.push(fixture("rdp/sw-resources-console-message.json"));
        server.push(worker_console_from(TARGET));

        // Then the first packet yielded is the document's
        assert_eq!(next_packet(&mut tab).await.from.as_deref(), Some(TARGET));
    }

    /// DBG-73: A column-less breakpoint resolves in a service worker's source,
    /// and the worker's thread is reached by its target actor.
    #[tokio::test]
    async fn service_worker_breakpoints_and_threads() {
        // Given a worker whose sw.js breaks on line 5 at columns 2 and 10, as captured
        let reply = rdp_reply(WORKER_SOURCE, json!({ "positions": { "5": [2, 10] } }));
        let overrides = vec![(
            (WORKER_SOURCE, "getBreakpointPositionsCompressed"),
            vec![reply],
        )];
        let (mut server, debugger) = with_a_service_worker(overrides).await;

        // When a breakpoint is set on that line without a column
        let bound = debugger
            .set_breakpoint_resolved(&location(WORKER_SCRIPT, 5, None), None)
            .await
            .expect("set");

        // Then it binds at the worker source's first column, through the breakpoint list
        assert_eq!(bound.location.column, Some(2));
        assert!(bound.resolved);
        let command = server.next_command_named("setBreakpoint").await;
        assert_eq!(command["to"], BP_LIST);
        // And the worker's thread and console are reached by its target actor
        let thread = debugger.thread_of(WORKER).expect("the worker's thread");
        assert_eq!(
            (thread.thread_actor(), thread.console_actor()),
            (WORKER_THREAD, WORKER_CONSOLE)
        );
    }

    /// DBG-74: `unwatch_service_workers` unwatches them one way and forgets them.
    #[tokio::test]
    async fn unwatch_service_workers_forgets_them() {
        // Given a debugger following a service worker
        let (mut server, debugger) = with_a_service_worker(vec![]).await;

        // When it stops watching service workers
        debugger.unwatch_service_workers().expect("unwatch");

        // Then a one-way unwatchTargets for them went out
        let command = server.next_command().await;
        assert_eq!(
            (command["to"].as_str(), command["type"].as_str()),
            (Some(WATCHER), Some("unwatchTargets"))
        );
        assert_eq!(command["targetType"], "service_worker");
        // And the worker is forgotten at once: Firefox may never say it ended
        assert!(debugger.service_worker_targets().is_empty());
        // And unwatching again sends nothing
        debugger.unwatch_service_workers().expect("no-op");
        server.assert_no_command(QUIET).await;

        // When a form still in flight arrives, then a sentinel source of the tab
        server.push(from_watcher("rdp/sw-target-available.json"));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));
        // Then the worker is not followed again
        eventually("the sentinel", || {
            debugger.sources().iter().any(|s| s.actor == "sentinel")
        })
        .await;
        assert!(debugger.service_worker_targets().is_empty());

        // When it watches them again, and Firefox announces the running worker under a new actor
        debugger.watch_service_workers().await.expect("watch again");
        let mut again = from_watcher("rdp/sw-target-available.json");
        again["target"]["actor"] = json!("W2");
        server.push(again);
        // Then the request went out again, and only the new actor is followed:
        // the mock's form of the forgotten actor is stale (Firefox never reuses one)
        assert_eq!(
            server.next_command_named("watchTargets").await["targetType"],
            "service_worker"
        );
        eventually("the new actor", || {
            !debugger.service_worker_targets().is_empty()
        })
        .await;
        let actors: Vec<String> = debugger
            .service_worker_targets()
            .into_iter()
            .map(|worker| worker.actor)
            .collect();
        assert_eq!(actors, ["W2"]);
    }

    /// DBG-75: `detach` also unwatches the service workers, after the frames.
    #[tokio::test]
    async fn detach_unwatches_the_service_workers_too() {
        // Given a debugger following a service worker
        let (mut server, debugger) = with_a_service_worker(vec![]).await;

        // When it detaches
        timeout(Duration::from_millis(500), debugger.detach())
            .await
            .expect("detach must not wait for the one-way unwatch requests")
            .expect("detached");

        // Then the resources, the frames and the service workers are unwatched, in that order
        let mut seen = Vec::new();
        for _ in 0..3 {
            let command = server.next_command().await;
            seen.push((
                command["type"].as_str().map(str::to_string),
                command["targetType"].as_str().map(str::to_string),
            ));
        }
        let expect =
            |kind: &str, target: Option<&str>| (Some(kind.to_string()), target.map(str::to_string));
        assert_eq!(
            seen,
            [
                expect("unwatchResources", None),
                expect("unwatchTargets", Some("frame")),
                expect("unwatchTargets", Some("service_worker")),
            ]
        );
    }

    /// DBG-78: A source whose actor is gone (a worker Firefox stopped) is
    /// skipped when resolving a column; the others are still asked.
    #[tokio::test]
    async fn a_dead_source_is_skipped_when_resolving_a_column() {
        // Given two inline scripts of the page, the first one's actor gone
        let gone = rdp_reply(SOURCE, json!({ "error": "noSuchActor", "message": "gone" }));
        let second = rdp_reply(
            SECOND,
            fixture("rdp/breakpoint-positions-inline-second.json"),
        );
        let (server, debugger) = attached(vec![
            ((SOURCE, "getBreakpointPositionsCompressed"), vec![gone]),
            ((SECOND, "getBreakpointPositionsCompressed"), vec![second]),
        ])
        .await;
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": SECOND, "url": PAGE, "introductionType": "scriptElement" }]),
        ));
        eventually("the second inline script", || debugger.sources().len() == 2).await;

        // Then line 9 still breaks in the second script
        let at = debugger.breakable_column(PAGE, 9).await;
        assert_eq!(at.expect("answered"), Breakable::At(2));

        // And when the only source with the URL is gone, the URL counts as not loaded
        let gone = rdp_reply(SOURCE, json!({ "error": "noSuchActor", "message": "gone" }));
        let overrides = vec![((SOURCE, "getBreakpointPositionsCompressed"), vec![gone])];
        let (_server, debugger) = attached(overrides).await;
        let none = debugger.breakable_column(PAGE, 9).await;
        assert_eq!(none.expect("answered"), Breakable::NotLoaded);
    }

    /// DBG-79: A target that ended is not brought back by an old form of it
    /// (one a filter that lags behind replays).
    #[tokio::test]
    async fn an_ended_target_is_not_brought_back_by_an_old_form() {
        // Given a followed service worker that Firefox stopped
        let (server, debugger) = with_a_service_worker(vec![]).await;
        server.push(from_watcher("rdp/sw-target-destroyed.json"));
        eventually("the worker gone", || {
            debugger.service_worker_targets().is_empty()
        })
        .await;

        // When its old available form arrives again, then a sentinel source of the tab
        server.push(from_watcher("rdp/sw-target-available.json"));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));

        // Then it is not followed again
        eventually("the sentinel", || {
            debugger.sources().iter().any(|s| s.actor == "sentinel")
        })
        .await;
        assert!(debugger.service_worker_targets().is_empty());
    }

    /// Like Firefox, but refusing to watch the targets of `target_type`.
    fn refusing(target_type: &'static str) -> crate::test_support::Handler {
        let inner = rdp_firefox_like(vec![]);
        Box::new(move |packet| {
            if packet["targetType"] == target_type && packet["type"] == "watchTargets" {
                let refused = json!({ "error": "unknownError", "message": "refused" });
                return vec![rdp_reply(WATCHER, refused)];
            }
            inner(packet)
        })
    }

    /// DBG-80: A failed `watch_service_workers` unwatches them one way, and a
    /// later call asks again.
    #[tokio::test]
    async fn a_failed_watch_of_service_workers_is_undone() {
        // Given a Firefox that refuses to watch service workers
        let mut server = MockServer::start_rdp(refusing("service_worker")).await;
        let client = client_for(&server, TIMEOUT).await;
        let debugger = Debugger::attach_selected(&client).await.expect("attach");
        server.next_command_named("watchResources").await;

        // When the debugger watches them
        let error = failure(debugger.watch_service_workers().await);

        // Then the refusal is returned, and a one-way unwatchTargets follows the request
        assert!(
            matches!(error, BidiError::ProtocolError { .. }),
            "{error:?}"
        );
        for kind in ["watchTargets", "unwatchTargets"] {
            let command = server.next_command().await;
            assert_eq!(
                (command["type"].as_str(), command["targetType"].as_str()),
                (Some(kind), Some("service_worker"))
            );
        }
        // And no worker is followed, and a second call asks again
        assert!(debugger.service_worker_targets().is_empty());
        let _ = debugger.watch_service_workers().await;
        assert_eq!(server.next_command().await["type"], "watchTargets");
    }

    // The captured dedicated worker (`rdp/worker-*.json`).
    const DEDICATED: &str = "server1.conn0.watcher58.process8//workerTarget19/workerTarget5";
    const DEDICATED_THREAD: &str = "server1.conn0.watcher58.process8//workerTarget19/thread1";
    const DEDICATED_CONSOLE: &str = "server1.conn0.watcher58.process8//workerTarget19/console2";
    const DEDICATED_SOURCE: &str = "server1.conn0.watcher58.process8//workerTarget19/source6";
    const DEDICATED_SCRIPT: &str = "http://127.0.0.1:38241/dw/worker.js";

    /// An attached debugger watching the tab's dedicated workers, the
    /// captured one announced with its `worker.js` source (by the mock, after
    /// the reply, as Firefox does).
    async fn with_a_dedicated_worker(overrides: Vec<RdpOverride>) -> (MockServer, Debugger) {
        let (mut server, debugger) = attached(overrides).await;
        debugger.watch_workers().await.expect("watch");
        server.next_command_named("watchTargets").await;
        eventually("the worker's source", || {
            !debugger.worker_sources(DEDICATED).is_empty()
        })
        .await;
        (server, debugger)
    }

    /// DBG-81: `watch_workers` asks the watcher for dedicated worker targets, once.
    #[tokio::test]
    async fn watch_workers_asks_the_watcher_once() {
        // Given an attached debugger
        let (mut server, debugger) = attached(vec![]).await;

        // When it watches the tab's dedicated workers, twice
        debugger.watch_workers().await.expect("watch");
        debugger.watch_workers().await.expect("again");

        // Then the watcher was asked once, for worker targets
        let command = server.next_command().await;
        assert_eq!(
            (command["to"].as_str(), command["type"].as_str()),
            (Some(WATCHER), Some("watchTargets"))
        );
        assert_eq!(command["targetType"], "worker");
        server.assert_no_command(QUIET).await;
    }

    /// DBG-82: A dedicated worker is followed from its announcement to its
    /// end, with its sources and thread, apart from the service workers.
    #[tokio::test]
    async fn dedicated_workers_are_followed_while_alive() {
        // Given a debugger following the captured dedicated worker
        let (server, debugger) = with_a_dedicated_worker(vec![]).await;

        // Then it is known with its actors, id and script
        let expected = WorkerTarget {
            actor: DEDICATED.to_string(),
            thread_actor: DEDICATED_THREAD.to_string(),
            console_actor: DEDICATED_CONSOLE.to_string(),
            target_type: "worker".to_string(),
            id: Some("114418db-0bea-4620-8753-7213d0faf32a".to_string()),
            url: Some(DEDICATED_SCRIPT.to_string()),
        };
        assert_eq!(debugger.worker_targets(), [expected]);
        assert_eq!(
            debugger.worker_sources(DEDICATED)[0].actor,
            DEDICATED_SOURCE
        );
        // And its thread is reached by its target actor
        let thread = debugger.thread_of(DEDICATED).expect("the worker's thread");
        assert_eq!(thread.thread_actor(), DEDICATED_THREAD);
        // And it is no service worker, and no frame
        assert!(debugger.service_worker_targets().is_empty());
        assert!(debugger.service_worker_sources(DEDICATED).is_empty());
        assert!(debugger.frame_targets().is_empty());

        // When it is terminated
        server.push(from_watcher("rdp/worker-target-destroyed.json"));
        // Then it is gone
        eventually("the worker gone", || debugger.worker_targets().is_empty()).await;
    }

    /// DBG-83: `on_worker_resource` only yields the dedicated workers'
    /// packets, and `on_service_worker_resource` leaves them out.
    #[tokio::test]
    async fn on_worker_resource_yields_only_the_dedicated_workers() {
        // Given a debugger following both kinds of workers, and a filter on each kind's console
        let (server, debugger) = with_a_dedicated_worker(vec![]).await;
        debugger.watch_service_workers().await.expect("watch");
        eventually("the service worker", || {
            !debugger.service_worker_targets().is_empty()
        })
        .await;
        let mut dedicated = debugger.on_worker_resource("console-message");
        let mut service = debugger.on_service_worker_resource("console-message");

        // When the tab's document logs, then the service worker, then the dedicated worker
        server.push(worker_console_from(TARGET));
        server.push(fixture("rdp/sw-resources-console-message.json"));
        server.push(fixture("rdp/worker-resources-console-message.json"));

        // Then each filter yields its own kind's packet first
        let packet = next_packet(&mut dedicated).await;
        assert_eq!(packet.from.as_deref(), Some(DEDICATED));
        let messages = parse_resources(&packet, "console-message");
        assert_eq!(messages[1]["arguments"], json!(["dw error"]));
        assert_eq!(
            next_packet(&mut service).await.from.as_deref(),
            Some(WORKER)
        );
        // And a dedicated worker's message is in no service worker's stream
        server.push(fixture("rdp/worker-resources-console-message.json"));
        server.push(worker_console_from(WORKER));
        assert_eq!(
            next_packet(&mut service).await.from.as_deref(),
            Some(WORKER)
        );
    }

    /// DBG-84: `unwatch_workers` unwatches the dedicated workers only, and
    /// `detach` unwatches every kind still watched.
    #[tokio::test]
    async fn unwatch_workers_leaves_the_service_workers() {
        // Given a debugger following both kinds of workers
        let (mut server, debugger) = with_a_dedicated_worker(vec![]).await;
        debugger.watch_service_workers().await.expect("watch");
        server.next_command_named("watchTargets").await;
        eventually("the service worker", || {
            !debugger.service_worker_targets().is_empty()
        })
        .await;

        // When it stops watching dedicated workers
        debugger.unwatch_workers().expect("unwatch");

        // Then a one-way unwatchTargets for them went out, and they are forgotten
        let command = server.next_command().await;
        assert_eq!(
            (command["type"].as_str(), command["targetType"].as_str()),
            (Some("unwatchTargets"), Some("worker"))
        );
        assert!(debugger.worker_targets().is_empty());
        // And the service workers are still followed
        assert_eq!(debugger.service_worker_targets().len(), 1);

        // When it detaches
        debugger.detach().await.expect("detached");
        // Then only the frames and the service workers are unwatched, after the resources
        let mut seen = Vec::new();
        for _ in 0..3 {
            let command = server.next_command().await;
            seen.push(command["targetType"].as_str().map(str::to_string));
        }
        assert_eq!(
            seen,
            [None, Some("frame".into()), Some("service_worker".into())]
        );
        server.assert_no_command(QUIET).await;
    }

    /// DBG-85: `detach` unwatches both kinds of workers, dedicated ones first.
    #[tokio::test]
    async fn detach_unwatches_every_kind_of_worker() {
        // Given a debugger that watched service workers, then dedicated workers
        let (mut server, debugger) = attached(vec![]).await;
        debugger.watch_service_workers().await.expect("watch");
        debugger.watch_workers().await.expect("watch");
        for _ in 0..2 {
            server.next_command_named("watchTargets").await;
        }

        // When it detaches
        debugger.detach().await.expect("detached");

        // Then the frames, the dedicated workers and the service workers are unwatched, in that order
        let mut seen = Vec::new();
        for _ in 0..4 {
            let command = server.next_command().await;
            seen.push(command["targetType"].as_str().map(str::to_string));
        }
        let expected = [None, Some("frame"), Some("worker"), Some("service_worker")];
        assert_eq!(seen, expected.map(|kind| kind.map(str::to_string)));
        server.assert_no_command(QUIET).await;
    }

    /// DBG-88: Dedicated workers are not followed while only service workers
    /// are watched.
    #[tokio::test]
    async fn dedicated_workers_are_ignored_unless_watched() {
        // Given a debugger following a service worker, not watching dedicated workers
        let (server, debugger) = with_a_service_worker(vec![]).await;

        // When a dedicated worker is announced, then a source of the tab, which marks the point
        server.push(from_watcher("rdp/worker-target-available.json"));
        server.push(sources_announced(
            TARGET,
            json!([{ "actor": "sentinel", "url": "u" }]),
        ));

        // Then it is followed as neither kind, and has no thread here
        eventually("the sentinel", || {
            debugger.sources().iter().any(|s| s.actor == "sentinel")
        })
        .await;
        assert!(debugger.worker_targets().is_empty());
        let services: Vec<String> = debugger
            .service_worker_targets()
            .into_iter()
            .map(|worker| worker.actor)
            .collect();
        assert_eq!(services, [WORKER]);
        assert!(debugger.thread_of(DEDICATED).is_none());
    }

    /// DBG-89: A failed `watch_workers` is undone without touching the
    /// service workers.
    #[tokio::test]
    async fn a_failed_watch_of_workers_leaves_the_service_workers() {
        // Given a debugger following a service worker, on a Firefox that refuses dedicated workers
        let mut server = MockServer::start_rdp(refusing("worker")).await;
        let client = client_for(&server, TIMEOUT).await;
        let debugger = Debugger::attach_selected(&client).await.expect("attach");
        debugger.watch_service_workers().await.expect("watch");
        server.next_command_named("watchTargets").await;
        server.next_command_named("watchTargets").await;
        eventually("the service worker", || {
            !debugger.service_worker_targets().is_empty()
        })
        .await;

        // When the debugger watches dedicated workers
        let error = failure(debugger.watch_workers().await);

        // Then the refusal is returned, and only a one-way unwatchTargets for them follows
        assert!(
            matches!(error, BidiError::ProtocolError { .. }),
            "{error:?}"
        );
        for kind in ["watchTargets", "unwatchTargets"] {
            let command = server.next_command().await;
            assert_eq!(
                (command["type"].as_str(), command["targetType"].as_str()),
                (Some(kind), Some("worker"))
            );
        }
        server.assert_no_command(QUIET).await;
        // And the service workers are still followed and watched: detach unwatches them
        assert_eq!(debugger.service_worker_targets().len(), 1);
        debugger.detach().await.expect("detached");
        let mut seen = Vec::new();
        for _ in 0..3 {
            seen.push(server.next_command().await["targetType"].clone());
        }
        assert_eq!(seen, [Value::Null, json!("frame"), json!("service_worker")]);
    }

    /// A page that registers `/sw.js`, then sets `window.ready`.
    const SW_PAGE: &str = "<!doctype html><script>window.ready = navigator.serviceWorker\
        .register('/sw.js').then(() => navigator.serviceWorker.ready)\
        .then(r => r.active.state);</script>";
    /// The worker: line 2 is breakable.
    const SW_SCRIPT: &str = "self.addEventListener('message', () => {\n  console.log('sw');\n});\n";
    /// A page that starts the dedicated worker `/w.js`.
    const WORKER_PAGE: &str = "<!doctype html><script>window.w = new Worker('/w.js');</script>";
    /// The dedicated worker: line 2 is breakable.
    const DEDICATED_WORKER_SCRIPT: &str = "onmessage = () => {\n  console.log('w');\n};\n";

    /// Serves `script` for every `.js` path and `page` for the others, one
    /// request per connection.
    async fn serve_a_page(listener: tokio::net::TcpListener, page: &str, script: &str) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0u8; 2048];
            let read = stream.read(&mut request).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&request[..read]);
            let path = request.split_whitespace().nth(1).unwrap_or("/");
            let (kind, body) = if path.ends_with(".js") {
                ("text/javascript", script)
            } else {
                ("text/html", page)
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    }

    /// A real Firefox's BiDi and RDP connections, and a tab that loaded `page`
    /// from a local server answering every `.js` with `script`; and its origin.
    async fn real_firefox_tab(
        page: &'static str,
        script: &'static str,
    ) -> (
        String,
        crate::browser::BrowserClient,
        RdpClient,
        crate::tab::Tab,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let origin = format!("http://{}", listener.local_addr().expect("address"));
        tokio::spawn(serve_a_page(listener, page, script));
        let limit = Duration::from_secs(5);
        let browser = crate::browser::BrowserClient::connect("127.0.0.1:9222", limit)
            .await
            .expect("BiDi connect");
        let rdp = RdpClient::connect("127.0.0.1:6000", limit)
            .await
            .expect("RDP connect");
        let tab = browser.new_tab("about:blank").await.expect("tab");
        let loaded = crate::browser::ReadinessState::Complete;
        tab.navigate(&format!("{origin}/"), loaded)
            .await
            .expect("navigate");
        (origin, browser, rdp, tab)
    }

    /// Evaluates `expression` in `tab`, awaiting its promise.
    async fn evaluate_in(tab: &crate::tab::Tab, expression: &str) {
        let params = json!({ "expression": expression, "target": tab.script_target(), "awaitPromise": true });
        tab.send_raw_command("script.evaluate", params)
            .await
            .expect("evaluated");
    }

    /// Asks `debugger` where line 2 of `script` breaks until a source with
    /// that URL is known, for up to 5 s.
    async fn breakable_line_2(debugger: &Debugger, script: &str) -> Breakable {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let found = debugger.breakable_column(script, 2).await.expect("asked");
            if found != Breakable::NotLoaded || Instant::now() > deadline {
                return found;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Breaks on line 2 of `script`, wakes the worker with `wake` (evaluated
    /// in `tab`), and resumes the target that paused through its thread: that
    /// target's actor.
    async fn pause_in_the_worker(
        debugger: &Debugger,
        tab: &crate::tab::Tab,
        script: &str,
        wake: &str,
    ) -> Option<String> {
        let at = location(script, 2, None);
        debugger.set_breakpoint(&at, None).await.expect("set");
        let mut states = debugger.on_any_thread_state();
        evaluate_in(tab, wake).await;
        let packet = timeout(Duration::from_secs(5), states.next())
            .await
            .ok()??
            .ok()?;
        let paused = parse_thread_states(&packet)
            .iter()
            .any(|state| matches!(state, ThreadState::Paused { .. }));
        let from = packet.from?;
        debugger.thread_of(&from)?.resume().await.ok()?;
        paused.then_some(from)
    }

    /// Asserts that `script` was breakable, that a worker with that script was
    /// listed, and that one of the listed workers paused.
    fn assert_followed(
        breakable: Breakable,
        workers: &[WorkerTarget],
        script: &str,
        paused: Option<String>,
    ) {
        assert!(matches!(breakable, Breakable::At(_)), "{breakable:?}");
        assert!(
            workers.iter().any(|w| w.url.as_deref() == Some(script)),
            "{workers:?}"
        );
        let paused = paused.expect("a pause, resumed through its thread");
        assert!(workers.iter().any(|w| w.actor == paused), "{paused}");
    }

    /// A page that loads `/app.js`.
    const APP_PAGE: &str = "<!doctype html><script src=\"/app.js\"></script>";
    /// `go()` hands `hit` an object of 43 keys, one a string of 20 000
    /// characters: its grip previews 10 keys and the string's first 1 000.
    /// Line 2 is breakable.
    const APP_SCRIPT: &str = "function hit(obj) {\n  return obj;\n}\n\
        window.go = () => { const obj = { a: { b: 1 }, when: new Date(0), s: 'y'.repeat(20000) }; \
        for (let i = 0; i < 40; i++) obj['k' + i] = i; return hit(obj); };\n";

    /// DBG-94: Real Firefox: a paused frame's object is read whole through
    /// its grip, and the grip outlives the pause.
    #[tokio::test]
    #[ignore = "needs a running Firefox on :9222 and :6000 (tests/firefox.sh start)"]
    async fn real_firefox_reads_a_paused_frames_object_whole() {
        // Given a tab paused in `hit`, with the object in a local
        let (origin, browser, rdp, tab) = real_firefox_tab(APP_PAGE, APP_SCRIPT).await;
        let debugger = Debugger::attach_to_context(&rdp, tab.context_id())
            .await
            .expect("attach");
        let script = format!("{origin}/app.js");
        let breakable = breakable_line_2(&debugger, &script).await;
        debugger
            .set_breakpoint(&location(&script, 2, None), None)
            .await
            .expect("set");
        let mut states = debugger.on_thread_state();
        evaluate_in(&tab, "setTimeout(go, 0); 1").await;
        let paused = timeout(Duration::from_secs(5), states.next()).await;
        let packet = paused.expect("paused").expect("a state").expect("a packet");
        let frame = parse_thread_states(&packet)
            .into_iter()
            .find_map(|state| match state {
                ThreadState::Paused { frame, .. } => frame,
                ThreadState::Resumed => None,
            });
        let frame = frame.expect("a paused frame").actor;

        // When the local's grip is taken, and its JSON text asked of its object
        let thread = debugger.thread();
        let grip = thread.evaluate_on_frame(&frame, "obj").await.expect("grip");
        let object = grip.result["actor"].as_str().expect("an object grip");
        let json = thread
            .evaluate_on_object(object, "JSON.stringify(_self)")
            .await
            .expect("evaluated");
        let text = rdp.text_of(&json.result).await.expect("read");
        // And, once resumed, the grip is asked again
        thread.resume().await.expect("resumed");
        let keys = thread
            .evaluate_on_object(object, "Object.keys(_self).length")
            .await
            .expect("evaluated");
        let _ = debugger.detach().await;
        let _ = tab.close().await;
        let _ = browser.end().await;

        // Then the JSON came as a long string, and was read whole
        assert!(matches!(breakable, Breakable::At(_)), "{breakable:?}");
        assert_eq!(json.result["type"], "longString", "{}", json.raw);
        let value: Value = serde_json::from_str(&text.expect("a string")).expect("JSON");
        let read = value.as_object().expect("an object");
        assert_eq!(read.len(), 43);
        assert_eq!(value["a"]["b"], 1);
        assert_eq!(value["when"], "1970-01-01T00:00:00.000Z");
        assert_eq!(value["s"].as_str().map(str::len), Some(20_000));
        // And the grip still held the object after the pause
        assert_eq!(keys.result, 43, "{}", keys.raw);
    }

    /// DBG-77: Real Firefox: the tab's service worker is followed, a
    /// breakpoint binds in its script, and its pause is resumed through its thread.
    #[tokio::test]
    #[ignore = "needs a running Firefox on :9222 and :6000 (tests/firefox.sh start)"]
    async fn real_firefox_follows_the_tabs_service_worker() {
        // Given a tab whose page registered a service worker
        let (origin, browser, rdp, tab) = real_firefox_tab(SW_PAGE, SW_SCRIPT).await;
        evaluate_in(&tab, "window.ready").await;

        // When its debugger watches the tab's service workers
        let debugger = Debugger::attach_to_context(&rdp, tab.context_id())
            .await
            .expect("attach");
        debugger.watch_service_workers().await.expect("watch");

        // Then the worker's script is known, a breakpoint can bind in it, and the worker is listed
        let script = format!("{origin}/sw.js");
        let breakable = breakable_line_2(&debugger, &script).await;
        let workers = debugger.service_worker_targets();
        // And the worker pauses there, and is resumed through its own thread
        let wake =
            "navigator.serviceWorker.ready.then(r => { r.active.postMessage('x'); return 1; })";
        let paused = pause_in_the_worker(&debugger, &tab, &script, wake).await;
        let unregister = "navigator.serviceWorker.getRegistrations()\
            .then(all => Promise.all(all.map(r => r.unregister())))";
        evaluate_in(&tab, unregister).await;
        let _ = debugger.detach().await;
        let _ = tab.close().await;
        let _ = browser.end().await;
        assert!(workers.iter().all(WorkerTarget::is_service_worker));
        assert_followed(breakable, &workers, &script, paused);
    }

    /// DBG-87: Real Firefox: the tab's dedicated worker is followed, a
    /// breakpoint binds in its script, and its pause is resumed through its thread.
    #[tokio::test]
    #[ignore = "needs a running Firefox on :9222 and :6000 (tests/firefox.sh start)"]
    async fn real_firefox_follows_the_tabs_dedicated_worker() {
        // Given a tab whose page started a dedicated worker
        let (origin, browser, rdp, tab) =
            real_firefox_tab(WORKER_PAGE, DEDICATED_WORKER_SCRIPT).await;

        // When its debugger watches the tab's dedicated workers
        let debugger = Debugger::attach_to_context(&rdp, tab.context_id())
            .await
            .expect("attach");
        debugger.watch_workers().await.expect("watch");

        // Then the worker's script is known, a breakpoint can bind in it, and the worker is listed
        let script = format!("{origin}/w.js");
        let breakable = breakable_line_2(&debugger, &script).await;
        let workers = debugger.worker_targets();
        // And the worker pauses there, and is resumed through its own thread
        let paused = pause_in_the_worker(&debugger, &tab, &script, "w.postMessage('x'); 1").await;
        let _ = debugger.detach().await;
        let _ = tab.close().await;
        let _ = browser.end().await;
        assert!(workers.iter().all(WorkerTarget::is_dedicated_worker));
        assert_followed(breakable, &workers, &script, paused);
    }
}
