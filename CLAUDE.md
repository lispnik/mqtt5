# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

An MQTT v5 client and broker in Common Lisp (SBCL). The protocol is pure Lisp; TLS is pluggable (cl+ssl or pure-tls). Dependencies are managed with ocicl, tests use fiveam.

## Commands

```sh
# Dependencies (the ocicl/ directory is gitignored; ocicl.csv should be committed)
ocicl install usocket bordeaux-threads cl+ssl pure-tls fiveam

# Whole suite; exits non-zero on failure
make test

# One suite: codec, topics, broker, client, tls, interop, websocket, persistence, bridge (all children of the root suite mqtt5)
sbcl --non-interactive --eval '(asdf:load-system "mqtt5/tests")' \
     --eval '(uiop:quit (if (fiveam:run! (quote mqtt5/tests::codec)) 0 1))'

# One test, by its (test NAME ...) symbol
sbcl --non-interactive --eval '(asdf:load-system "mqtt5/tests")' \
     --eval '(uiop:quit (if (fiveam:run! (quote mqtt5/tests::operation-timeout)) 0 1))'

# Every program in examples/; each starts its own broker on a free port (tls.lisp needs openssl)
make examples

# One example
sbcl --non-interactive --load examples/pubsub.lisp

# Broker benchmarks (under 30 s): msgs/s, latency, CPU/consing/flushes per message.
# BENCH_SCENARIOS=fan-in,fan-out,connections,trie,route,store picks some;
# BENCH_PROFILE=flat runs sb-sprof. Numbers are noisy on a shared machine:
# compare medians of runs alternating old and new code, or the route
# scenario, which is timed on the thread's CPU clock.
make bench

# Fuzz the codec and a live broker (minutes; exits non-zero on findings)
make fuzz
FUZZ_CODEC=200000 FUZZ_BROKER=5000 FUZZ_SEED=42 make fuzz
```

CI (`.github/workflows/test.yml`) runs `make test`, `make examples` and a short `make fuzz` on Linux, using the versions pinned in `ocicl.csv`. It fails if any test was skipped. A local SBCL may resolve dependencies from elsewhere first (for example a user-wide ASDF source registry), so a local pass does not prove the pinned versions work. Run with a clean `HOME` that has only `ocicl setup` in `.sbclrc` to reproduce CI.

There is no separate lint or build step; loading the system compiles it. Treat new compiler warnings as failures.

The examples exercise the public API, so a public API change should keep `make examples` running.

The TLS tests need `openssl` on the PATH (they generate a throwaway PKI in the temp directory), and the interop tests need `mosquitto`, `mosquitto_pub` and `mosquitto_sub` (version 2.1 or later for the WebSocket ones, which use `--ws`; CI installs it from the mosquitto PPA). When a tool is missing those tests are skipped, not failed, so a green run does not mean they ran. On macOS, `brew install mosquitto` provides all three (the `mosquitto` binary lands in `/opt/homebrew/sbin`).

## Architecture

Four ASDF systems, all in `mqtt5.asd`: `mqtt5` (core, depends only on usocket and bordeaux-threads), `mqtt5/cl+ssl` and `mqtt5/pure-tls` (one file each under `src/tls/`), and `mqtt5/tests`. Everything lives in the single package `mqtt5`. The core system is `:serial t`, so a new source file must be placed in the component list in dependency order.

Layers, bottom up:

- **`buffer` / `utf8` / `properties` / `packets` / `codec`**: the wire format. Packets are CLOS objects with generic accessors (`packet-id` works on any packet that has one). Properties are a keyword plist; only `:user-properties` (list of `(name . value)` conses) and `:subscription-identifiers` (list of integers) hold lists. Decoding errors signal `mqtt-protocol-violation` subclasses carrying the MQTT reason code, which the broker and client turn into CONNACK/DISCONNECT codes.
- **`topics`**: topic validation and matching, shared-subscription parsing, and the subscription trie the broker uses. Code that walks topic levels must be iterative: a 65535-byte topic can have 32768 levels, and recursing once per level overflows a thread's stack and kills the broker.
- **`transport`**: a byte transport over plain TCP or a TLS backend. Client and broker both sit on top of it.
- **`websocket`**: MQTT over WebSocket. After the opening handshake, `websocket-upgrade` replaces the transport's stream with a `websocket-stream` (a Gray stream) over the TCP or TLS stream, so the IO mode is unchanged; `transport-base-stream` keeps the stream underneath (the TLS backends need it for peer certificates). Its `listen` is true only when data-frame payload is waiting, and the reader answers pings itself under the stream's write lock (taken after the transport's send lock). Closing goes through `transport-begin-close`, which sends a Close frame and leaves the transport open so the reader sees the peer's answer. On other transports it is just `transport-shutdown`. After the Close goes out, incoming data frames are discarded and outgoing ones are refused. SHA-1 and base64 are implemented here to keep the core free of dependencies.
- **`client`** and **`broker`**: independent of each other; both are built on the codec and transport only.
- **`store`**, **`persistence`** and **`client-persistence`**: state across restarts. `store` holds opaque records and knows nothing about MQTT: the exported `store` protocol (four required generic functions, the rest defaulted), `file-store` (snapshot plus append-only log, CRC per record, its own writer thread for group commit; fsync and flock are called through `sb-alien`), `memory-store`, and the record encoding helpers. `persistence` encodes the broker's records and has the `persist-*` functions `broker.lisp` calls at every mutation, plus loading and snapshots. `client-persistence` does the same for a client's `:session-store`.
- **`bridge`**: broker bridges. A bridge is a `client` running inside the broker with auto-reconnect and a session store, plus a supervisor thread (first connection, and again if the client gives up) and a forwarder thread (local messages to the remote broker). Local messages reach it through in-process subscriptions (`local-subscription` with a `no-local` origin); remote messages are published locally with `publish-stored` and the origin `$bridge/<name>`, which the bridge's own local subscriptions skip, so nothing loops back. `start-broker` and `stop-broker` call `start-bridges` and `stop-bridges`. The bridge lock is a leaf: never take the broker or client lock while holding it.

### Transport and TLS backends

A TLS backend is an object registered with `register-tls-backend` that implements `tls-backend-client-stream` and `tls-backend-server-stream`. Each returns the stream plus an IO mode, and the mode drives how the transport is read:

- `:full-duplex` (plain TCP, pure-tls): the reader blocks in `read-packet` while other threads write.
- `:polled` (cl+ssl): an OpenSSL SSL object cannot be read and written concurrently, so the socket is non-blocking and the reader polls it, then reads under the same lock the writers use.

Transport rules that the client and broker both rely on:

- Exactly one thread reads a transport. Any thread may send, serialized by the transport's send lock.
- Only the reader thread calls `transport-close`, after its loop ends. Other threads call `transport-shutdown` to wake it, optionally passing a condition saying why, which the client reports to `:on-disconnect`.
- A send can block forever on a peer that stops reading, and the client sends while holding its lock. `watch-writes` registers a transport with a process-wide watchdog thread that shuts it down when a send makes no progress for its write timeout; both the client and the broker use it. Don't add a blocking send that bypasses `transport-send-octets`.

A backend also implements `tls-backend-prepare-server`, which loads and checks a listener's certificate, key and CA files (signalling if they are unusable or the key does not match) and returns the state its server handshakes use. That state lives in the `tls-options` object (`server-state`, via `server-tls-state`), so it is loaded once per options object. To pick up new files, `prepare-server-tls` makes a fresh copy and prepares it; the broker's listeners (`listener` structures, each with its own accept thread) get theirs that way, and `reload-listener-tls` swaps a listener's options under the listener's lock. The accept thread reads them once per accepted connection, so a reload affects new handshakes only. Never reuse one options object for reloaded files.

The core never references cl+ssl or pure-tls symbols. Keep it that way so `mqtt5` loads without either.

Pitfalls:

- `read-sequence` on a TLS stream may return short without being at EOF: pure-tls returns what it has when the next TLS record has not arrived, which happens with any body over one record (~16 KB). `read-packet` loops until the body is complete and treats only a read that makes no progress as end of stream. Any new code reading from a transport stream must do the same.
- On macOS, pure-tls delegates chain verification to Security.framework and always evaluates with the TLS *server* policy, so clientAuth-only client certificates are rejected ("not permitted for this usage", surfaced as a `tls-certificate-error` with an empty message, alert 42). The pure-tls backend's `tls-backend-server-stream` therefore binds `pure-tls:*use-macos-keychain*` to NIL around the server handshake (`call-with-lisp-verification`), so pure-tls's own verifier checks client certificates against the listener's trust store. This works around an upstream bug (pure-tls 20260726); remove it once upstream passes the client-auth purpose through.

### Client threading

Each connected client has a reader thread (dispatches packets, owns closing the transport), a keepalive thread, a delivery thread (runs `:on-message`, then sends the acknowledgement, so acks leave in arrival order), and a reconnect thread while reconnecting. All client state is guarded by the client's lock. Lock order is always ack lock (which orders `receive-message` acknowledgements against the delivery thread), then client lock, then transport send lock.

QoS 1/2 publishes, subscribes, unsubscribes, re-authentication and requests are tracked as operation objects keyed by packet identifier; blocking calls wait on the operation, and `:wait nil` returns it.

### Broker threading

One accept thread per listener (listeners can be added and removed while the broker runs), a reader and a writer thread per connection, and one housekeeping thread (keep alive, will delays, session expiry). A single broker lock guards sessions, subscriptions and retained messages; the sections of `broker.lisp` marked "broker lock held" assume the caller holds it. Outbound packets are queued to the connection's writer thread, so a slow subscriber never blocks a publisher. State is in memory, mirrored to the store if the broker has one.

The writer sends everything queued for it with one flush (`write-batch`), keeping the store gating below. `route-message` binds `*publish-encodings*` so that subscribers that get the same PUBLISH share one encoding (`shared-publish-octets`). QoS 0 copies are the same octet vector, so never mutate queued octets. QoS 1/2 copies have their own packet identifier patched in. Anything that makes an outgoing PUBLISH differ per connection must go into that cache's key or bypass the cache. Topic aliases bypass it: for a client that accepts aliases, `send-delivery` queues an `aliasable` (the packet plus the full, possibly shared, octets), and the writer encodes a copy that carries the alias (`aliased-octets`).

### Persistence rules

- Every change to a session's subscriptions, queued or in-flight deliveries, inbound QoS 2 ids, will or expiry, and to the retained table, must call the matching `persist-*` function (or `set-retained`, `drop-delivery`) under the broker lock. A missed call shows up as a mismatch in the `store-mirrors-broker` test and in `make fuzz`, which compare the live state with a reload of the store.
- Appending a record does no I/O (it is called under the broker lock). `conn-send` tags each outgoing item with the store's latest LSN and the writer waits for it to be durable, which is what makes a PUBACK mean "kept". Lock order: broker lock, then the store's lock.
- Message bodies are shared: `stored-message-refs` counts stored references (deliveries with an id, retained entries, a session's `logged-will`). Never mutate a stored message that has an id; `publish-will` copies the will for that reason.
- Times in records are universal times (`put-time`/`get-time`); monotonic `(now)` values do not survive a restart.
- A session that has ended (`session-ended`) records nothing more: a connection being taken over can still run handlers against it.
- Snapshots capture values under the lock and encode them later (`snapshot-records` returns a function): capture anything mutable (delivery state, a message's current id) into the closure, never read it at encode time.
- Client: a publish is sent only after its record is durable (state `:storing` until then), PUBREL only after the `:pubrel` record, and PUBREC only after the inbound QoS 2 id. These waits happen without the client lock. Only an acknowledgement, a lost session or a clean start removes a stored publish (`forget-op`); a connection failure does not, and `restore-stored-ops` brings it back at the next `connect`.

## Tests

`tests/support.lisp` has the harness to use rather than reinvent:

- `with-test-broker` / `with-test-client`: a broker on a free port (`*port*`) and a connected client.
- `with-raw-connection`, `raw-send`, `raw-read`, `raw-connect`: raw sockets, for packets the client API refuses to build.
- `with-fake-server` / `fake-accept`: a scripted server, for client behaviour our broker never provokes.
- `ensure-pki`, `pki-file`, `with-mosquitto`, `program-available-p`: external tools; guard tests on availability so they skip cleanly.
- `make-short-read-stream`: a stream whose `read-sequence` returns short, for transport-reading code.
- `clear-tls-session-cache`: pure-tls keeps a process-wide TLS 1.3 session ticket cache per host name, so a test that expects a full handshake (for example one that expects a certificate to be rejected) must clear it first.

The tests package imports internal symbols from `mqtt5` explicitly in `tests/package.lisp`; add to that list when a test needs another internal.

The README states the number of checks `make test` runs; update it when adding tests.

## Conventions

- Every source file starts with the same header: file name, `SPDX-License-Identifier: MIT`, and the copyright line. Follow it in new files.
- Comments and tests cite the MQTT v5 specification by section or conformance statement (for example `MQTT-3.2.2-5`).
- New public API must be exported in `src/package.lisp` and documented in `README.md`.
