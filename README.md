# mxl-handover

Updates without interruption for MXL media functions: a new version of a
function starts next to the running one, takes over its state, then its
output flows at an agreed grain. Consumers keep reading the same flows and
never miss a grain.

The contract (the orchestrator's side, the API, the rules) is lm-mxl-stack's
`docs/function-handover.md`. This repository is the function's side of it:
a Rust crate, and the same as one C++ header ([C++](#c)). The crate:

- `Handover`: which grains this process writes (standby, active,
  releasing, released), the freeze, whether it keeps its state and flows;
- `Handover::start` and `Presence`: every process of an instance holds a
  shared lock on `.mxl-handover.lock` in its state directory (the instance's
  volume, shared by both versions); a process started with
  `LM_HANDOVER=standby` is a standby only while another one holds it (or, a
  version without the lock, writes any flow in its output domain: libmxl
  writers hold a shared `flock` on a flow's `data` file). Alone (after a
  reboot, or when the old one is gone) it starts active;
- `router`: `GET /api/v1/handover` and `freeze`, `load`, `release`,
  `activate`, `register`, `abort` (axum 0.8);
- `guard`: middleware answering 503 to control while a standby, frozen or
  handed over.

## Using it

```rust
// Start-up, first thing (before opening any flow); keep `presence` alive for the whole run:
let (handover, presence) = mxl_handover::Handover::start(&state_dir, &output_domain)?;
let handover = Arc::new(handover);
if !handover.is_standby() { node.start_registration(); }

// Routes and guard:
let app = Router::new()
    .route(/* your API */)
    .merge(mxl_handover::router(handover.clone(), Arc::new(MyFunction { .. })))
    .layer(axum::middleware::from_fn_with_state(handover.clone(), mxl_handover::guard));

// Engine, per grain n:
if handover.writes(n) { /* draw, commit grain n */ handover.wrote(n); }
else if handover.warms() { /* draw into a scratch buffer: warm when taking over */ }
handover.set_ready(all_outputs_open);

// Shutdown:
if handover.is_registered() { node.shutdown(..).await; }
if handover.owns_state() { save_state(); remove_output_domain(); }
```

`MyFunction` implements `mxl_handover::Function`: its version, grain index
and rate, `busy()` (something moves: a freeze waits), `snapshot(freeze)`
(the state, taken under the lock that guards control, `freeze()` called
while holding it), `load(snapshot)` (async; may read files) and
`register()`.

## C++

`cpp/include/mxl_handover.hpp` is the same in one header (C++17, no
dependencies): vendor it (copy it to your `third_party/`, keep its version
line). It doesn't bring an HTTP server or a JSON library: `handle()` and
`guard()` take method, path and body and answer status and JSON, so they fit
whatever server the function has; the function's snapshot is JSON text made
with its own JSON library.

```cpp
mxl_handover::Presence presence;  // keep it for the whole run
mxl_handover::Handover handover{mxl_handover::Handover::start(stateDir, outputDomain, presence)};

// in the HTTP handler, before your routes:
if (auto r = mxl_handover::guard(handover, req.method, req.path); r.handled) return reply(r);
if (auto r = mxl_handover::handle(handover, myFunction, req.method, req.path, req.body); r.handled) return reply(r);
```

`myFunction` implements `mxl_handover::Function` (`version`, `grain_index`,
`grain_rate`, `busy`, `snapshot(freeze, busy)`, `load`, `register_nmos`);
the engine and shutdown use the same calls as in Rust. The header's top
comment has the whole recipe. Its tests: `cmake -S cpp -B build && cmake
--build build && ctest --test-dir build`.

Used by lm-mxl-mixer (from 2.8.2). Licence: MIT OR Apache-2.0.
