# Changelog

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
