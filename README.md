# mxl-handover

Updates without interruption for MXL media functions: a new version of a
function starts next to the running one, takes over its state, then its
output flows at an agreed grain. Consumers keep reading the same flows and
never miss a grain.

The contract (the orchestrator's side, the API, the rules) is lm-mxl-stack's
`docs/function-handover.md`. This crate is the function's side of it in Rust:

- `Handover`: which grains this process writes (standby, active,
  releasing, released), the freeze, whether it keeps its state and flows;
- `Handover::at_start`: a standby (`LM_HANDOVER=standby`) only while
  another process writes its flows (libmxl writers hold a shared `flock` on
  a flow's `data` file);
- `router`: `GET /api/v1/handover` and `freeze`, `load`, `release`,
  `activate`, `register`, `abort` (axum 0.8);
- `guard`: middleware answering 503 to control while a standby, frozen or
  handed over.

## Using it

```rust
// Start-up, before opening the output flows yourself:
let handover = Arc::new(mxl_handover::Handover::at_start(&output_domain, pgm_flow_id));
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

Used by lm-mxl-mixer (from 2.8.2). Licence: MIT OR Apache-2.0.
