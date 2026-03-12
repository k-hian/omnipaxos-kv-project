## Jepsen test client (Clojure) for Rust HTTP shim

This folder provides a **Jepsen `Client` implementation** which talks to the Rust shim:

- `POST /put` with JSON `{"key":"x","value":"10"}`
- `POST /get` with JSON `{"key":"x"}`
- `GET /end` to shut down a client and save results

### Indeterminate operations

If a request **times out** or **cannot connect** (e.g., during a partition), the Jepsen client returns the operation as:

- `:type :info` with `:error :timeout` or `:error :connect`

This marks the outcome as **indeterminate**: the operation might or might not have taken effect.

### Mixed read/write generator

`rw-generator` emits an infinite mix of `:read` and `:write` operations (configurable `read-ratio`).

### Notes

- The shim must return JSON for `/get` containing the value, e.g. `{"status":"ok","value":"10"}`. The Rust shim in this repo has been updated accordingly.

