# Changelog

## 0.3.0

- **`Handover::start(state_dir, output_domain)` and `Presence`** (Rust and
  C++): every process of an instance holds a shared lock on
  `.mxl-handover.lock` in its state directory for its whole run; a
  `LM_HANDOVER=standby` process is a standby when another one holds it, or
  (a version without the lock) writes any flow in the output domain.
  `at_start` (one fixed flow) is deprecated: on the dev VM a multiviewer
  writing its head 1 in another format than configured made the new
  version start active, register the same NMOS node and, stopped by the
  orchestrator's undo, remove the running one's output domain.
- `any_writer(domain)`.

## 0.2.0

- **C++**: `cpp/include/mxl_handover.hpp`, one header (C++17, no
  dependencies) to vendor into a C++ function: the same state, start-up
  check, requests and guard as the crate, transport-neutral (method, path,
  body in; status and JSON out) for any HTTP server, the snapshot as JSON
  text from the function's own JSON library. Tests: `cpp/tests` (doctest),
  the crate's cases; CI with g++ and clang++.
- The Rust crate is unchanged.

## 0.1.0

- The crate: `Handover`, `Handover::at_start`, `other_writer`, `router`,
  `guard`, `Function` (from lm-mxl-mixer 2.8.1's handover).
