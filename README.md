# mqtt5

An MQTT version 5 client and broker in Common Lisp. The protocol is pure Lisp.
TLS is pluggable: use cl+ssl (OpenSSL) or pure-tls (pure Common Lisp TLS 1.3),
on the client and the broker independently.

Developed on SBCL with ocicl and fiveam.

## Getting started

```sh
ocicl setup                       # once per machine; configures ~/.sbclrc
cd mqtt5
ocicl install usocket bordeaux-threads cl+ssl pure-tls fiveam
make test                         # or: sbcl --eval '(asdf:test-system "mqtt5")'
```

`ocicl install` writes `ocicl.csv` with the resolved versions. Commit that file
and the next `ocicl install` reproduces the same dependency set.

Systems:

| System           | Purpose                               | Depends on                  |
|------------------|---------------------------------------|-----------------------------|
| `mqtt5`          | codec, client, broker, TCP            | usocket, bordeaux-threads   |
| `mqtt5/cl+ssl`   | TLS backend `:cl+ssl`                 | cl+ssl (OpenSSL)            |
| `mqtt5/pure-tls` | TLS backend `:pure-tls`               | pure-tls                    |
| `mqtt5/tests`    | fiveam suite                          | both backends, fiveam       |

Load one or both TLS systems. With both loaded, `:backend` in the TLS options
picks one; otherwise `mqtt5:*default-tls-backend*`, else the first loaded.

## Client

```lisp
(mqtt5:with-client (c :host "localhost" :client-id "demo")
  (mqtt5:subscribe c "sensors/#" :qos 1)
  (mqtt5:publish c "sensors/t1" "21.5" :qos 1
                 :properties '(:content-type "text/plain"
                               :user-properties (("unit" . "C"))))
  (let ((m (mqtt5:receive-message c :timeout 5)))
    (format t "~a: ~a~%" (mqtt5:message-topic m) (mqtt5:message-payload-string m))))
```

Messages are queued for `receive-message` unless you pass
`:on-message (lambda (client message) ...)`. The handler runs on the client's
delivery thread; the acknowledgement is sent after it returns. It may publish,
subscribe or call `request`.

Publishing at QoS 1 or 2 blocks until the exchange completes and returns the
reason code (`0`, or `#x10` "no matching subscribers"). A failure code signals
`operation-failed`. Pass `:wait nil` to get an operation object back instead.

Subscriptions take a filter string, `(filter &key qos no-local
retain-as-published retain-handling)`, or a list of these:

```lisp
(mqtt5:subscribe c '(("a/+" :qos 2 :no-local t)
                     ("$share/workers/jobs" :qos 1))
                 :subscription-identifier 7)
;; => (2 1)  granted QoS or failure codes, then the SUBACK properties
```

Persistent sessions with automatic reconnection:

```lisp
(mqtt5:make-client :host "broker" :client-id "plant-7"
                   :clean-start nil :session-expiry-interval 3600
                   :auto-reconnect t :reconnect-delay 1 :max-reconnect-delay 30
                   :will '(:topic "plants/7/status" :payload "offline" :qos 1 :retain t
                           :properties (:will-delay-interval 10)))
```

While reconnecting, QoS 1/2 publishes queue and go out after the reconnect.
If the server resumed the session, unacknowledged messages are resent with
DUP set and in their original order. If it did not, publishes that were
already sent fail with `session-lost`, as MQTT-3.2.2-5 requires, and
subscriptions are re-sent (`:resubscribe t`, the default).

Request/response (4.10):

```lisp
(mqtt5:request c "svc/upcase" "hello" :timeout 5)   ; => response MESSAGE
```

The client also handles:

- Flow control: it honours the server's receive maximum and enforces its own.
- Topic aliases: it resolves inbound aliases, and with `:auto-topic-alias t`
  it assigns outbound ones.
- Limits: it respects the server's maximum packet size, maximum QoS and retain
  availability, and the server keep alive.
- Enhanced authentication and re-authentication: `:authentication-method`,
  `:auth-handler`, `reauthenticate`.
- Disconnects: `disconnect` takes a reason code and can change the session
  expiry.

### Restarts

Some client errors have restarts, so a handler (or you, in the debugger) can
recover. Each restart has a function of the same name that takes the
condition, so it can be passed straight to `handler-bind`:

| Signalled by | Condition | Restart |
| --- | --- | --- |
| `message-payload-string` | `invalid-utf8` | `use-replacement-character` (one U+FFFD per invalid sequence, as Unicode recommends), `use-value` |
| any operation's timeout | `mqtt-timeout` | `continue-waiting` (optionally for a given number of seconds) |
| `publish` above the server's maximum QoS | `operation-failed` (`#x9B`) | `downgrade-qos` |
| `publish` with retain the server does not support | `operation-failed` (`#x9A`) | `publish-without-retain` |
| `publish` with a property it may not send | `invalid-publish-property` | `drop-property` |
| `connect`, any error | | `retry-connect` |
| `connect` refused with `#x9C`/`#x9D` and a Server Reference | `connection-refused` | `use-server-reference` |

```lisp
;; Forward a message: its subscription identifiers are the protocol's to set.
(handler-bind ((mqtt5:invalid-publish-property #'mqtt5:drop-property))
  (mqtt5:publish c "archive/in" (mqtt5:message-payload m)
                 :properties (mqtt5:message-properties m)))

;; Follow a server redirect (4.11).
(handler-bind ((mqtt5:connection-refused #'mqtt5:use-server-reference))
  (mqtt5:connect c))
```

`use-server-reference` connects to the first server the reference names. With
no port, that server's default port (1883, or 8883 with TLS) is used. Each
`connect` call follows at most five redirects and never returns to a server it
has already tried. Past that point the restart is not offered, so two servers
referring to each other cannot keep the client going round.

Timeouts are signalled without holding the client's lock, so the client keeps
running while a handler or the debugger decides. An operation that timed out
stays registered, so a late acknowledgement still completes it.

## Broker

```lisp
(defvar *broker*
  (mqtt5:start-broker
   (mqtt5:make-broker
    :listeners (list '(:port 1883)
                     (list :port 8883
                           :tls (mqtt5:make-tls-options
                                 :backend :pure-tls
                                 :certificate "server.crt" :key "server.key"
                                 :ca-file "ca.crt" :verify :required)))
    :authenticate (lambda (client-id username password)
                    (declare (ignore client-id))
                    (check-password username password))
    :authorize-publish (lambda (client-id username topic qos retain) ...)
    :authorize-subscribe (lambda (client-id username filter qos) ...))))

(mqtt5:broker-publish *broker* "$SYS/uptime" "42")
(mqtt5:stop-broker *broker*)
```

Supported:

- **Delivery:** QoS 0/1/2 with exactly-once handling of duplicates, plus
  retained messages and all three retain-handling options.
- **Subscription options:** retain-as-published, No Local, subscription
  identifiers, and shared subscriptions (round robin, preferring connected
  members).
- **Sessions:** persistent sessions with expiry, session takeover, and assigned
  client identifiers.
- **Will messages:** published with will delay; a reconnect before the delay
  cancels the will.
- **Message expiry:** applies to retained and queued messages.
- **Flow control:** receive maximum in both directions.
- **Client topic aliases:** inbound aliases from clients are honoured.
- **Limits and keep alive:** maximum packet size in both directions, maximum
  QoS, server keep alive and keep-alive enforcement.
- **Authentication:** enhanced authentication and re-authentication
  (`:enhanced-authenticate`).
- **Protocol errors:** CONNACK/DISCONNECT reason codes for errors. MQTT 3.1.1
  clients are refused with a 3.1.1-format CONNACK they can read.

A packet carrying a reason code its type does not allow (a PUBACK with `#x92`,
say) is a protocol error. Decoding signals `invalid-reason-code`, a
`protocol-error` with readers `invalid-reason-code-code` and
`invalid-reason-code-packet-kind`. The client and broker answer it with
DISCONNECT `#x82`. When you call `read-packet` or `decode-packet-octets`
yourself, two restarts are available:

```lisp
(handler-bind ((mqtt5:invalid-reason-code #'mqtt5:accept-reason-code)) ; keep it
  (mqtt5:decode-packet-octets octets))
(handler-bind ((mqtt5:invalid-reason-code (lambda (c) (declare (ignore c))
                                            (use-value #x80))))           ; replace it
  (mqtt5:decode-packet-octets octets))
```

`valid-reason-code-p` tells whether a packet kind (`:puback`, `:suback`, ...)
may carry a code.

Sessions and retained messages are kept in memory. There is no persistence
across broker restarts, no WebSocket transport and no bridging.

## TLS

`make-tls-options` keys: `:backend`, `:verify`, `:ca-file`, `:ca-directory`,
`:certificate`, `:key`, `:key-password` (cl+ssl only), `:hostname`,
`:alpn-protocols`. On a client, `:verify` (default true) checks the server
certificate and host name against `:ca-file`, or the system store if none is
given. On a listener, `:verify` is `nil`, `:optional` or `:required` for client
certificates.

How each backend is driven:

- **cl+ssl:** OpenSSL does not allow one SSL object to be read and written by
  two threads at once. On SBCL, the cl+ssl backend therefore switches the
  socket to non-blocking and runs the connection in *polled* mode: the reader
  waits on the descriptor, then reads under the same lock writers use.
- **pure-tls:** it keeps separate read and write state and runs full duplex.
  It speaks TLS 1.3 only, and keeps a process-wide session ticket cache by
  host name, so later connections to the same host resume the earlier session
  and its authentication. That is standard TLS 1.3 behaviour, but note it if
  you connect to one host with different credentials.

## Tests

`make test` runs 592 checks:

- **Codec:** every packet type, malformed and fuzzed input, UTF-8 edge cases and property
  rules.
- **Topics:** matching, including the `$` rules, and the subscription trie.
- **Broker features:** end to end through the client and through raw sockets.
- **Client edge cases:** scripted with a fake server.
- **TLS:** both backends on both sides, including mutual TLS, a rogue CA,
  host-name mismatch and concurrent traffic on one connection.
- **Interoperability:** with Eclipse Mosquitto.

The TLS tests need `openssl` and the interop tests need `mosquitto`,
`mosquitto_pub` and `mosquitto_sub`. Without those tools the tests are
skipped, not failed.

`make fuzz` fuzzes the codec and a live broker for a few minutes and exits
non-zero on any finding. `FUZZ_CODEC`, `FUZZ_BROKER` and `FUZZ_SEED` set the
number of inputs, the number of broker sessions and the seed. A failing run
prints its seed so it can be reproduced.

CI (`.github/workflows/test.yml`) runs the tests, the examples and a short
fuzz run on Linux. It uses the dependency versions pinned in `ocicl.csv`, and
it fails if any test was skipped.

## Examples

`examples/` has runnable programs for the client, the broker and TLS; see
`examples/README.md`. `make examples` runs them all.

## License

MIT. See LICENSE.
