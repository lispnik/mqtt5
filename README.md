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

A subscription can have its own handler, which receives the messages whose
topics its filters match:

```lisp
(mqtt5:subscribe c "sensors/+/temperature" :qos 1
                 :handler (lambda (client message)
                            (record-temperature (mqtt5:message-topic message)
                                                (mqtt5:message-payload-string message))))
(mqtt5:subscribe c "$share/workers/jobs" :handler #'run-job)
```

Handlers run on the delivery thread, like `:on-message`. A message whose
topic matches several handlers' filters goes to each of them. Messages that
match no handler go to `:on-message`, or to `receive-message`. A handler is
registered before the SUBSCRIBE is sent, so it also receives the retained
messages that follow the SUBACK. It is dropped for a filter the server
refuses, survives reconnection, and is removed by `unsubscribe`.

Either way, a QoS 1 or 2 message is acknowledged only once the application has
it: when the handler returns, or when `receive-message` hands it over. A slow
consumer therefore holds up the server through its receive maximum (4.9)
instead of growing an unbounded queue. QoS 0 messages have no flow control, so
at most `:max-queued-messages` (default 10000) of them wait for
`receive-message`; newer ones are dropped and logged.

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

While reconnecting, publishes queue and go out after the reconnect (QoS 0
ones up to `:max-queued-messages`), and `subscribe`, `unsubscribe` and
`request` wait for the connection, up to their timeout. If the server resumed
the session, unacknowledged messages are resent with DUP set and in their
original order. If it did not, publishes that were already sent fail with
`session-lost`, as MQTT-3.2.2-5 requires, and subscriptions are re-sent
(`:resubscribe t`, the default).

A client's own half of the session can survive a restart of its process too
(4.1). Give it a store, `make-file-store` or `make-memory-store` as for the
broker (see Persistence), with one directory per client:

```lisp
(mqtt5:make-client :host "broker" :client-id "plant-7"
                   :clean-start nil :session-expiry-interval 3600
                   :session-store (mqtt5:make-file-store "/var/lib/plant-7/"))
```

`connect` opens the store and `disconnect` closes it. The store keeps:

- QoS 1/2 publishes not yet acknowledged, with their packet identifiers,
  state and order;
- the QoS 2 packet identifiers received but not yet released;
- an identifier the server assigned, which is reused when `:client-id` is
  empty.

A client created later on the same store resends the unfinished publishes when
it connects, and recognises a QoS 2 message the server resends as a duplicate.
Nobody waits for those publishes; they finish when the server acknowledges
them. A QoS 1/2 `publish` returns (or, with `:wait nil`, hands back its
operation) only once its record is durable. A clean start discards the stored
state, as MQTT 3.1.2.4 requires. Losing the connection does not: an operation
that failed with `connection-lost` is still sent at the next `connect`.

Reconnection backs off exponentially, with jitter so that clients dropped
together do not return together. A DISCONNECT or CONNACK carrying a Server
Reference (`#x9C`/`#x9D`, 4.11) is followed at once, with the same hop limit as
`use-server-reference`. A refusal that retrying cannot fix (bad credentials,
client identifier rejected, not authorized, banned, unsupported protocol
version or authentication method, will problems) ends reconnection: waiting
operations fail and `:on-disconnect` is called with the `connection-refused`
condition.

A server that stops reading would otherwise block the client's sends, and
with them its keep alive, until TCP gives up, which can take many minutes, or
forever if the server is alive. If a send makes no progress for
`:write-timeout` seconds (default 30, `nil` to wait forever), the connection
is treated as lost: the send signals `connection-lost` and auto-reconnect
takes over. `:on-disconnect` receives a `connection-lost` naming the cause
when the client closed the connection itself (no PINGRESP, or the write
timeout).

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

### Several servers

`:servers` replaces `:host`, `:port` and `:url` with a list of servers to try
in turn. Each entry is a URL as for `:url`, a list `(host [port])`, or a plist
with `:host`, `:port`, `:tls`, `:websocket`, `:proxy`, `:username` and
`:password`. The client's own `:tls`, `:websocket` and `:proxy` are the
defaults for entries that leave them out; a URL decides TLS and WebSocket
itself (with the client's `:tls` options for `mqtts://` and `wss://`). A user
name and password in an entry are used for that server instead of the
client's.

```lisp
(mqtt5:make-client :servers '("mqtts://a.example.com" "mqtts://b.example.com"
                              ("10.0.0.7" 1883))
                   :tls '(:ca-file "ca.crt")
                   :client-id "plant-7" :auto-reconnect t)
```

`connect` always starts with the first server and moves on to the next when
one cannot be reached or refuses. Only the last server's failure is
signalled, with `retry-connect`, which tries them all again starting with the
one that failed last. A refusal that another server would repeat (the ones
that end auto-reconnect, above) is signalled at once.

Reconnection works in rounds: each round tries the server the client was
connected to first, since most drops are brief, then the others in list
order, wrapping around. The backoff delay is applied between rounds, not
between the servers of one round. `client-current-server` returns the host
and port the client is connected to (or last tried), and the index of its
entry in `:servers`.

A Server Reference (4.11) takes the client off the list for that connection:
on reconnection it is followed at once, ahead of the rest of the round, and on
`connect` the `use-server-reference` restart is offered for the refusal that
is signalled (the last server's). The servers already tried count as tried
for the redirect loop check. A new `connect` starts from the list again, and so,
with several servers, does the round after one that failed.

### Proxies

`:proxy` connects through an HTTP proxy (the CONNECT method, with Basic
authentication) or a SOCKS5 proxy (RFC 1928, with RFC 1929 user name and
password). TLS and the WebSocket handshake run through the tunnel, so the
broker's certificate is still verified against the broker's host name.

```lisp
(mqtt5:make-client :host "broker.example.com" :tls t
                   :proxy "http://user:secret@proxy.corp:3128")
(mqtt5:make-client :host "broker.example.com"
                   :proxy "socks5h://127.0.0.1:9050")   ; the proxy resolves the name
(mqtt5:make-client :host "broker.example.com"
                   :proxy (mqtt5:make-proxy :type :socks5 :host "proxy" :port 1080
                                            :username "u" :password "p"))
```

The URL schemes are `http://` (default port 8080), `socks5://` (the client
resolves the broker's host name and sends the address) and `socks5h://` (the
proxy resolves it, for names only the proxy can see). `:proxy` also takes the
result of `make-proxy`, or a plist of its arguments: `:type` (`:http`,
`:socks5` or `:socks5h`), `:host`, `:port`, `:username` and `:password`. `:connect-timeout` bounds connecting
to the proxy and, separately, its handshake. A refusal, failed authentication
or a proxy that cannot reach the broker signals `proxy-error`; auto-reconnect
treats it as any other failed connection.

Environment variables are read only when asked for: `:proxy :environment`
uses `ALL_PROXY` (or `all_proxy`; a URL as above, `http://` if it has no
scheme) unless `NO_PROXY` (or `no_proxy`, a comma-separated list of host
names and domain suffixes, or `*`) names the broker's host.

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
| `connect`, any error (with `:servers`, the last server's) | | `retry-connect` |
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

While a hook runs, `mqtt5:*connection*` is the client's connection, readable
with `connection-client-id`, `connection-username`, `connection-peer-address`,
`connection-peer-port`, `connection-connected-at` (a universal time),
`connection-connect-properties` (the CONNECT packet's properties, a plist) and
`connection-peer-certificate`. With a TLS listener that receives a client
certificate, the last returns a `peer-certificate` with
`peer-certificate-common-names` and `peer-certificate-fingerprint` (SHA-256
octets), so authentication can rely on the certificate:

```lisp
:authenticate (lambda (client-id username password)
                (declare (ignore username password))
                (let ((cert (mqtt5:connection-peer-certificate mqtt5:*connection*)))
                  (and cert (member client-id (mqtt5:peer-certificate-common-names cert)
                                    :test #'string=))))
```

An error signalled by `authenticate`, `enhanced-authenticate`,
`authorize-publish` or `authorize-subscribe` is logged and answered with `#x80`
(Unspecified error): the CONNACK refuses the connection, or the PUBACK or
SUBACK entry refuses that one request, and the client stays connected.

`authenticate` may return a plist of CONNACK properties as a second value,
and `enhanced-authenticate` as a fourth (with `:success` or a refusing reason
code). A refusal can explain itself, and an accepted client can be told more:

```lisp
:authenticate (lambda (client-id username password)
                (cond ((banned-p username)
                       (values #x8A '(:reason-string "banned until Monday"
                                      :user-properties (("retry-after" . "2026-12-21")))))
                      ((check-password username password)
                       (values t '(:server-keep-alive 30
                                   :user-properties (("tier" . "gold")))))))
```

| Property | On |
| --- | --- |
| `:reason-string`, `:user-properties` | any CONNACK |
| `:server-reference` | a `#x9C` (Use another server) or `#x9D` (Server moved) refusal |
| `:server-keep-alive` | success; the broker enforces it |
| `:session-expiry-interval` | success; still capped by `:maximum-session-expiry-interval` |
| `:response-information` | success; sent only if the client asked for it (MQTT-3.1.2-28) |

The broker sets the other CONNACK properties itself. Any other property, a
malformed value, or a reason code CONNACK cannot carry refuses the client with
`#x80` and logs the hook's mistake. A client that sets Request Problem
Information to 0 gets no reason string or user properties (MQTT-3.1.2-29), and
both are left out rather than exceed the client's maximum packet size
(MQTT-3.2.2-19, MQTT-3.2.2-20).

Server redirection (4.11) sends clients to another broker, which our client
follows with `use-server-reference` or, for a DISCONNECT, by auto-reconnecting
there:

```lisp
;; Refuse every client that authenticates with #x9C and a Server Reference
;; (#x9D, Server moved, with :redirect-permanent t).
(mqtt5:make-broker :redirect "other.example.com:1883")

;; Drain a running broker: refer new clients, then move the connected ones.
(setf (mqtt5:broker-redirect *broker*) "other.example.com:1883")
(mqtt5:broker-redirect-clients *broker* "other.example.com:1883"
                               :reason-string "maintenance")

;; One client, permanently.
(mqtt5:broker-disconnect-client *broker* "sensor-7" :reason-code #x9D
                                :server-reference "new.example.com")
```

The authentication hook can redirect particular clients by refusing with
`#x9C` or `#x9D` and a `:server-reference`.

Notification hooks run after the event, outside the broker lock, so they may
call the broker API. Errors they signal are logged.

- `:on-connect (lambda (connection) ...)`: after a client's CONNACK is sent.
- `:on-disconnect (lambda (connection) ...)`: when a connected client's
  connection ends, for any reason.
- `:on-publish (lambda (connection message) ...)`: when a client's PUBLISH is
  accepted.

In-process subscribers receive messages without a network client:

```lisp
(let ((sub (mqtt5:broker-subscribe *broker* "sensors/#"
                                   (lambda (m) (store (mqtt5:message-topic m)
                                                      (mqtt5:message-payload m))))))
  ...
  (mqtt5:broker-unsubscribe *broker* sub))
```

The function runs on the broker's local delivery thread, one message at a
time. Matching retained messages are delivered first unless `:retained nil` is
given. A local subscriber counts as a match, so publishers get `0` rather than
`#x10`. Shared subscriptions are for clients only.

Administration:

| Function | Does |
| --- | --- |
| `broker-clients` | Connections of the connected clients, oldest first |
| `broker-session-ids` | Client identifiers of all sessions, connected or not |
| `broker-disconnect-client` | Disconnect a client (DISCONNECT `#x98` by default, `#x9C` with `:server-reference`; optional `:reason-string`); the session stays |
| `broker-redirect-clients` | Disconnect every connected client with `#x9C` (or `#x9D` with `:permanent t`) and a Server Reference |
| `broker-redirect`, `broker-redirect-permanent` | The Server Reference new clients are refused with (`setf`-able; `nil` for none) |
| `broker-delete-session` | Discard a session, disconnecting its client |
| `broker-retained-messages` | Retained messages matching a filter (default `#`) |
| `broker-clear-retained` | Delete the retained messages matching a filter |
| `broker-stats` | Current state and counts since start, as a plist |

`broker-stats` reports:

- current state: clients, pending connections, sessions, subscriptions,
  retained, queued and in-flight messages, and uptime;
- counters since start: connections accepted and rejected, CONNECTs accepted
  and refused, packets, bytes and messages in each direction, messages
  dropped, quota refusals, protocol errors and keep-alive timeouts.

With `:sys-interval N`, the broker publishes these every N seconds as retained
messages on `$SYS/broker/<name>`, for example `$SYS/broker/clients` or
`$SYS/broker/bytes-received`. As usual, a `#` subscription does not match
`$SYS` topics; subscribe to `$SYS/#` explicitly.

Each connection's outbound queue holds at most `:max-send-queue` packets
(default 10000). A QoS 0 message for a subscriber whose queue is full is
dropped, so a subscriber that stops reading cannot exhaust the broker's
memory. QoS 1/2 delivery is already bounded by the client's receive maximum
and `:max-queued-messages`.

When a client's CONNECT advertises a Topic Alias Maximum, the broker sends
it topic aliases: the first PUBLISH on a topic assigns an alias and later ones
carry only the alias and an empty topic name. When all of the client's
aliases are in use, the least recently used one is reassigned. Aliases belong
to one network connection, so a client that reconnects (even resuming its
session) starts afresh and resent messages carry their full topic. Topics
shorter than `:outbound-topic-alias-minimum-length` characters (default 4)
are always sent in full, as is a message that only fits within the client's
maximum packet size without the alias property. `:outbound-topic-aliases nil`
turns this off. Our client accepts up to `:topic-alias-maximum` aliases
(default 16; 0 to refuse them).

Resource limits stop one client from exhausting the broker. All but
`:max-topic-levels` are unlimited by default, so set them on a broker that
untrusted clients can reach:

```lisp
(mqtt5:make-broker :max-connections 1000      ; clients connected at once
                   :max-sessions 5000         ; sessions, connected or not
                   :max-subscriptions 100     ; per session
                   :max-retained-messages 10000
                   :max-topic-levels 128      ; the default
                   :max-publish-rate 100)     ; PUBLISH packets per second per connection
```

A client that would exceed a quota gets reason code `#x97` (Quota exceeded),
in the CONNACK, the SUBACK entry, or the PUBACK/PUBREC. A QoS 0 PUBLISH has no
acknowledgement, so it is dropped. Each refusal is logged. Some cases are
always allowed:

- taking over a connected client's connection;
- resuming an existing session;
- replacing an existing subscription or retained message;
- deleting a retained message.

A client publishing faster than `:max-publish-rate` is disconnected with
`#x96` (Message rate too high); bursts of up to one second's worth are
allowed. A will whose retained copy would exceed `:max-retained-messages` is
still published, but not retained. `broker-publish` and `broker-subscribe` are
not limited.

Three more protections are on by default:

- `:maximum-packet-size` defaults to 1 MiB (`nil` allows the protocol's
  256 MiB). It is announced in CONNACK, so clients refuse to send larger
  packets, and a client that sends one anyway is disconnected with `#x95`.

- `:max-pending-connections` (default 1000) caps connections still in their
  TLS handshake or waiting to send CONNECT. Beyond it, new connections are
  closed at once, so a flood of connections that never send CONNECT cannot
  exhaust threads. `:connect-timeout` (default 10 seconds) bounds how long one
  may stay pending.
- `:write-timeout` (default 30 seconds) closes the connection of a client
  whose sends make no progress, as when it has stopped reading but keeps
  pinging. A connection the broker is closing, for a keep-alive timeout or a
  takeover for example, is forced shut after 2 seconds if its queue cannot be
  flushed.

Supported:

- **Delivery:** QoS 0/1/2 with exactly-once handling of duplicates, plus
  retained messages and all three retain-handling options.
- **Subscription options:** retain-as-published, No Local, subscription
  identifiers, and shared subscriptions (round robin, preferring connected
  members).
- **Sessions:** persistent sessions with expiry, session takeover, and assigned
  client identifiers, optionally kept across restarts (see Persistence).
- **Will messages:** published with will delay; a reconnect before the delay
  cancels the will.
- **Message expiry:** applies to retained and queued messages.
- **Flow control:** receive maximum in both directions.
- **Topic aliases:** inbound aliases from clients are honoured, and PUBLISH
  packets to a client that advertised a Topic Alias Maximum use aliases
  (`:outbound-topic-aliases`, see below).
- **Limits and keep alive:** maximum packet size in both directions, maximum
  QoS, server keep alive and keep-alive enforcement.
- **Authentication:** enhanced authentication and re-authentication
  (`:enhanced-authenticate`).
- **CONNACK from hooks and server redirection:** reason strings, user
  properties and server keep alive from the authentication hook; Server
  Reference in CONNACK and DISCONNECT (4.11).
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

### Listeners at run time

A running broker's listeners can change without a restart. `broker-listeners`
lists them as `listener` objects, in the order they were opened (those of
`:listeners` first), with readers `listener-port`, `listener-host` and
`listener-tls`. Functions that take a listener also accept its local port,
and `find-broker-listener` looks one up. `broker-listener-port` still gives
the port of the listener at an index.

```lisp
;; Open another listener; the arguments are those of a :listeners plist.
(defvar *wss* (mqtt5:add-broker-listener *broker* :port 8884 :websocket "/mqtt"
                                         :tls '(:certificate "server.crt"
                                                :key "server.key")))

;; A renewed certificate: new handshakes use it, connections already
;; established keep theirs.
(mqtt5:reload-listener-tls *broker* 8883)                    ; same files, read again
(mqtt5:reload-listener-tls *broker* 8883 '(:certificate "new.crt" :key "new.key"
                                           :ca-file "ca.crt" :verify :required))

;; Stop accepting on a listener.
(mqtt5:remove-broker-listener *broker* *wss*)
```

`reload-listener-tls` loads and checks the certificate, key and CA files
before it changes anything: an unreadable file, a file with no certificate, or
a key that does not belong to the certificate signals an error and the old
settings stay in force. `add-broker-listener` checks them the same way before
it binds the port, and so does `start-broker` for the listeners it opens.
Settings are read from the files once, when loaded, not at each handshake;
call `reload-listener-tls` after replacing the files. A client that resumes a
TLS 1.3 session from before the reload may not be shown the new certificate
until it makes a full handshake.

`remove-broker-listener` closes the listening socket; the connections it
accepted continue until they end or are closed with
`broker-disconnect-client`. Listeners added at run time last until
`stop-broker`: a later `start-broker` opens only those given to `make-broker`.

### Persistence

By default the broker keeps everything in memory. With a store it keeps its
state across restarts and crashes:

```lisp
(mqtt5:make-broker :store (mqtt5:make-file-store "/var/lib/mqtt5/")
                   :on-store-error (lambda (condition) (alert condition)))
```

`start-broker` loads the store before it opens any listener. The store keeps:

- sessions with a session expiry interval, with their subscriptions, their
  queued and in-flight QoS 1/2 messages, and the state of unfinished QoS 2
  exchanges in both directions;
- the wills of connected clients;
- retained messages, except those on `$SYS` topics.

QoS 0 messages are never queued, so a restart loses none that would otherwise
have been delivered. Topic aliases, statistics and `broker-subscribe`
subscribers belong to the running process and are not kept.

Nothing is sent to a client until the state behind it is on disk. A PUBACK or
PUBREC therefore means the message survives a crash, and after a restart an
unacknowledged message is resent with DUP set and the same packet identifier.

`make-file-store` keeps a snapshot and an append-only log in its directory.
Its own thread writes the log, so concurrent acknowledgements share one fsync.
`:sync` says what acknowledgements wait for:

| `:sync` | Acknowledgement waits for | Survives |
| --- | --- | --- |
| `:ack` (default) | fsync (`F_FULLFSYNC` on macOS) | broker crash and power loss |
| `:interval` | the write to the OS; fsync every `:sync-interval` seconds (default 1) | broker crash |
| `:none` | the write to the OS; fsync on close | broker crash |

When the log outgrows `:compact-size` (default 64 MiB) and twice the snapshot,
the broker writes a new snapshot and deletes the old files. While holding its
lock, the broker only collects what the snapshot refers to; the store's thread
does the encoding and writing, so compaction pauses traffic only for a walk
over the sessions. On load, a record cut short or corrupted by a crash ends the log
with a warning; a corrupt snapshot stops the broker from starting. A lock on
the directory stops two brokers from sharing it. The lock is released when
the process dies, so a crash never leaves the directory locked.

Times are stored as wall-clock times, so session and message expiry keep
counting while the broker is down. A client that was connected when the
broker stopped or crashed counts as disconnected from the restart:

- its session expiry starts then;
- its will is published after its will delay, unless the client reconnects
  first.

`stop-broker` keeps the wills of a broker with a store in the same way. Pass
`:publish-wills t` to publish them at the stop instead, as a broker without a
store does.

If the store fails (a full disk, say), `:on-store-error` is called with the
condition. The broker keeps running from memory, but answers QoS 1/2 PUBLISHes
with `#x80` (Unspecified error) because it can no longer keep them.

`make-memory-store` keeps the records in memory. Passing it to a new broker
in the same process starts that broker with the state of a stopped one, which
is useful in tests.

Other storage (a database, say) plugs in as a subclass of `mqtt5:store`. A
store holds opaque records, octet vectors that the broker or client encodes. It
must implement four generic functions:

| Function | Does |
| --- | --- |
| `store-open` | Claim the store; return its records, oldest first |
| `store-append` | Add a record; return a log sequence number (LSN). Must not block: the caller holds its lock |
| `store-replace` | Make the given records the whole contents. They come as a list, or as a function returning one that may be called later on another thread. Records appended afterwards follow them |
| `store-close` | Make everything durable and release the store |

Five more have defaults suitable for a store whose `store-append` is durable
when it returns, and can be overridden for one that writes in the background:

| Function | Default |
| --- | --- |
| `store-start` | Does nothing. Called after loading, with a function to call if the store fails |
| `store-pending-lsn` | `nil`. The latest LSN not yet durable |
| `store-wait` | `t`. Waits for an LSN to be durable; returns `nil` if the store failed |
| `store-compact-wanted-p` | `nil`. True asks for a `store-replace` with a snapshot |
| `store-failed` | `nil`. The condition the store failed with |

### Bridging

A bridge connects the broker to another broker, as a client, and forwards
messages between them, like a mosquitto bridge:

```lisp
(mqtt5:make-broker
 :bridges (list (list "hq"                        ; the bridge's name
                      :url "mqtts://hq.example.com"
                      :username "site1" :password "secret"
                      :topics '(("sensors/#" :direction :out :qos 1 :remote-prefix "site1/")
                                ("commands/#" :direction :in :qos 1 :remote-prefix "site1/")
                                ("chat/#" :direction :both)))))
```

`:bridges` takes bridges from `make-bridge`, or lists of its arguments.
`(make-bridge name &key ...)` accepts the connection arguments of
`make-client` (`:host`, `:port`, `:url`, `:tls`, `:websocket`,
`:websocket-headers`, `:username`, `:password`, `:keep-alive`,
`:connect-timeout`, `:reconnect-delay`, `:max-reconnect-delay`), plus:

| Argument | Default | Meaning |
| --- | --- | --- |
| `:client-id` | `"<host name>.<name>"` | The bridge's client identifier at the remote broker |
| `:clean-start`, `:session-expiry-interval` | `nil`, 3600 | The bridge resumes its session at the remote broker |
| `:session-store` | a new memory store | Holds QoS 1/2 messages until the remote broker acknowledges them; pass a `make-file-store` to keep them across a restart of this process too |
| `:topics` | none | The forwarding rules, below |
| `:max-queued-messages` | 10000 | Local messages waiting for the bridge's client (while the first connection is made, say); newer ones are dropped beyond it |
| `:client-options` | none | More `make-client` arguments, such as `:user-properties` |

A rule is a pattern, or `(pattern &key (direction :out) (qos 0) local-prefix
remote-prefix)`, with mosquitto's `topic pattern direction qos local-prefix
remote-prefix` meaning: locally the rule covers `local-prefix` + pattern,
remotely `remote-prefix` + pattern, and a forwarded message has the one prefix
replaced by the other. `:out` forwards local messages to the remote broker,
`:in` remote messages to this one, `:both` both. With an empty pattern the
prefixes are full topic names, which renames a single topic. A message matching
several rules is forwarded once, by the first.

- **QoS:** a message is forwarded at the lower of the rule's QoS and its own.
  Outgoing QoS 1/2 messages go through the bridge's session store, so a remote
  outage loses none of them: the client keeps them and sends them when it
  reconnects. A message from the remote broker is acknowledged after it has
  been published locally (and, with a broker store, made durable).
- **Loops:** remote subscriptions use No Local, so what the bridge publishes is
  not sent back to it, and messages that came in over a bridge are never sent
  back out over the same bridge. They do go out over the broker's other
  bridges.
- **Retained messages:** remote subscriptions use Retain As Published and ask
  for the remote broker's retained messages, so retained state, deletions
  included, propagates in both directions. When it starts, a bridge also
  forwards the local retained messages its `:out` rules match.
- **Properties:** user properties, content type, payload format indicator,
  response topic and correlation data are passed on unchanged (the response
  topic is not remapped). The message expiry interval is passed on, reduced by
  the time the message waited in the bridge's queue (for a retained message,
  since it was published), but not by time spent queued in the client during
  an outage. Topic aliases and
  subscription identifiers belong to one connection and are dropped.
- **Hooks:** the bridge is trusted. Messages from the remote broker are
  published as `broker-publish` publishes them: `authorize-publish` and
  `on-publish` are not called, and the local subscriptions of `:out` rules are
  not checked by `authorize-subscribe`. What the bridge may do at the remote
  broker is that broker's decision.

Bridges start with `start-broker`, in the background: a remote broker that is
down only delays the connection, which the bridge retries with exponential
backoff, as it does after a lost connection. `stop-broker` stops them first,
discarding local messages not yet handed to the bridge's client. After a
reconnection without a session at the remote broker, the bridge subscribes
again.

| Function | Does |
| --- | --- |
| `(broker-add-bridge broker bridge)` | Add a bridge (or a list of `make-bridge` arguments), starting it if the broker is running |
| `(broker-remove-bridge broker bridge-or-name)` | Stop and remove a bridge; true if it was there |
| `(broker-bridges broker)`, `(broker-bridge broker name)` | The bridges; one by name |
| `(bridge-state bridge)` | `:stopped`, `:connecting` (not connected yet), `:connected` or `:reconnecting` |
| `(bridge-status bridge)` | A plist: `:name`, `:state`, `:address`, `:client-id`, `:connects`, `:connected-at` (a universal time), `:last-error`, `:messages-out`, `:messages-in`, `:messages-dropped`, `:queued` |

The bridge logs its connections and disconnections through
`*log-function*`.

## Logging

The client and broker are silent unless `mqtt5:*log-function*` is set to a
function of `(level format-control &rest args)`, with level one of `:debug`,
`:info`, `:warn`, `:error`. They log from their own threads, which do not see
a `let` binding, so set it globally:

```lisp
(setf mqtt5:*log-function*
      (lambda (level control &rest args)
        (format *error-output* "~&[~(~a~)] ~?~%" level control args)))
```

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

## WebSocket

MQTT can be carried over WebSocket (section 6), for browsers and networks
that pass only HTTP(S). A listener with `:websocket` accepts the WebSocket
opening handshake, either on any path (`t`) or only on the path given. With
`:tls`, the listener serves `wss`. A broker can mix listeners freely:

```lisp
(mqtt5:make-broker :listeners '((:port 1883)
                                (:port 8080 :websocket "/mqtt")
                                (:port 8443 :websocket "/mqtt"
                                 :tls (:certificate "server.crt" :key "server.key"))))
```

A client connects with `:websocket t` for the path `/mqtt`, or with a path
string. The port then defaults to 80, or 443 with `:tls`. `:url` is a
shorthand for these settings. `:websocket-headers` adds headers to the
handshake; ones that would inject a line break, or that the handshake sets
itself, are refused:

```lisp
(mqtt5:make-client :host "broker.example.com" :websocket t :tls t)  ; wss://broker.example.com/mqtt
(mqtt5:make-client :url "wss://broker.example.com/mqtt?token=abc"
                   :websocket-headers '(("Authorization" . "Bearer abc")))
```

`:url` accepts `mqtt://`, `mqtts://`, `ws://` and `wss://` URLs with an
optional `user:password@` (percent-decoded), port and, for WebSocket, a path
(default `/mqtt`). IPv6 addresses go in brackets. Arguments given explicitly
override the URL, so `:tls` can configure a `wss://` connection.

On the broker, two listener options protect a WebSocket listener:

- `:allowed-origins`, a list of origins or a function of the origin. Browsers
  always send an `Origin` header, so this stops pages on other sites from
  using a visitor's browser to reach the broker (cross-site WebSocket
  hijacking). Other origins get 403. A request without `Origin` is not from a
  browser and is allowed, so authenticate clients as well.
- `:trust-proxy t`, for a listener behind a reverse proxy: the client's
  address (`connection-peer-address`) is the last `X-Forwarded-For` entry, the
  one the proxy added. Earlier entries come from the client and are ignored.
  Set it only when the proxy is the only way to reach the listener.

```lisp
(:port 8080 :websocket "/mqtt"
 :allowed-origins ("https://app.example.com") :trust-proxy t)
```

Hooks can read the handshake: `connection-websocket-target` is the path and
query (`"/mqtt?token=abc"`), and `connection-websocket-header` gets a header by
name, so `authenticate` can check a token or cookie:

```lisp
:authenticate (lambda (client-id username password)
                (declare (ignore client-id username password))
                (let ((auth (mqtt5:connection-websocket-header mqtt5:*connection*
                                                               "Authorization")))
                  (and auth (valid-bearer-token-p auth))))
```

`connection-websocket-headers` returns all of them. For a client that did not
connect over WebSocket, all three return `nil`.

Both ends offer and select the `mqtt` subprotocol. Packets travel in binary
frames: a packet may span frames and a frame may carry several packets. Pings
are answered. Either end closes with the WebSocket closing handshake (RFC 6455
7.1.1), so a browser sees a clean close rather than code 1006. When the broker
ends a connection, it sends a Close frame (status 1000) after the DISCONNECT,
ignores anything else the client sends, and waits up to two seconds for the
client's Close. `disconnect` likewise sends a Close frame and waits up to two
seconds for the server's. The broker closes a connection that sends MQTT in a
text frame (MQTT-6.0.0-1, status 1003), that sends an unmasked frame (status
1002), or that does not finish the handshake within `:connect-timeout`. A
handshake the server refuses signals `websocket-handshake-failed` on the
client.

## Tests

`make test` runs 1085 checks:

- **Codec:** every packet type, malformed and fuzzed input, UTF-8 edge cases and property
  rules.
- **Topics:** matching, including the `$` rules, and the subscription trie.
- **Broker features:** end to end through the client and through raw sockets.
- **Client edge cases:** scripted with a fake server, server lists and
  failover, and HTTP CONNECT and SOCKS5 proxies (written in the tests) with
  and without authentication, over TCP, TLS and WebSocket.
- **TLS:** both backends on both sides, including mutual TLS, a rogue CA,
  host-name mismatch, concurrent traffic on one connection, and certificates
  reloaded on a running listener.
- **WebSocket:** the handshake and framing rules, ws and wss with both TLS
  backends, and frames arriving in short reads.
- **Interoperability:** with Eclipse Mosquitto, over TCP, TLS and WebSocket.
- **Bridging:** two brokers bridged in each direction, prefix remapping, no
  loops with `:both`, retained state, QoS 1 messages kept while the remote
  broker restarts, and a bridge to mosquitto.
- **Persistence:** restarts with both stores, all sync modes and a custom
  store, torn logs, compaction, and a broker process killed with `kill -9`
  while clients publish. Client session stores are tested against a scripted
  server: resends, QoS 2 in both directions, a lost session, clean start and
  an assigned identifier. Random traffic is also replayed to check that loading the store
  reproduces the live state.

The TLS tests need `openssl` and the interop tests need `mosquitto`,
`mosquitto_pub` and `mosquitto_sub`, version 2.1 or later for WebSocket. Without those tools the tests are
skipped, not failed.

`make fuzz` fuzzes the codec and a live broker for a few minutes and exits
non-zero on any finding. The broker records its state in a memory store, and
the fuzzer checks that loading the store reproduces it. `FUZZ_CODEC`, `FUZZ_BROKER` and `FUZZ_SEED` set the
number of inputs, the number of broker sessions and the seed. A failing run
prints its seed so it can be reproduced.

CI (`.github/workflows/test.yml`) runs the tests, the examples and a short
fuzz run on Linux. It uses the dependency versions pinned in `ocicl.csv`, and
it fails if any test was skipped.

## Performance

`make bench` runs `bench/broker-bench.lisp`, which takes under 30 seconds.
Each scenario starts its own broker and drives it from raw sockets in the same
process:

- **fan-in:** `BENCH_PUBLISHERS` (8) publishers to one subscriber, QoS 0 and 1.
- **fan-out:** one publisher to `BENCH_SUBSCRIBERS` (50) subscribers.
- **connections:** connect `BENCH_CONNECTIONS` (1000) clients; connections per
  second and memory per connection.
- **trie:** `BENCH_SUBSCRIPTIONS` (100,000) subscriptions with wildcards in
  the subscription trie; insert and match rates.
- **route:** the work one PUBLISH does under the broker lock, timed on the
  thread's CPU clock.
- **store:** QoS 1 fan-in with a file store.

Throughput runs report messages per second, p50 and p99 latency, and CPU
time, bytes consed and broker flushes per message. `BENCH_SCENARIOS`
(comma-separated) picks scenarios, `BENCH_SECONDS`, `BENCH_PAYLOAD` and
`BENCH_WINDOW` set the run length, payload size and messages in flight per
publisher, and `BENCH_PROFILE=flat` or `graph` profiles each scenario with
sb-sprof.

These numbers come from an 8-core Apple M-series laptop (SBCL 2.6.8,
64-byte payloads) that was running other heavy work at the time. They are
medians of three runs, alternating between old and new code, and runs varied
by up to 40%. Treat them as relative, not as capacity figures:

| Scenario | Before | After |
|---|---|---|
| fan-in 8→1 QoS 0 | 115k msg/s, p50 1.4 ms | 172k msg/s, p50 0.8 ms |
| fan-in 8→1 QoS 1 | 83k msg/s | 108k msg/s |
| fan-out 1→50 QoS 0 | 150k msg/s, p50 6.9 ms | 397k msg/s, p50 2.1 ms |
| fan-out 1→50 QoS 1 | 141k msg/s | 236k msg/s |
| file store 4→1 QoS 1 | 89k msg/s | 112k msg/s |
| route 1→50, CPU per PUBLISH under the lock | 83–103 µs | 10–11 µs |
| route 1→50 with 4 KB payloads | 1.7–2.0 ms | 10–23 µs |

Three changes produced these gains:

- Payloads are copied into packets as one block, not one octet at a time.
- Subscribers that get the same PUBLISH share one encoding, and QoS 1/2
  copies differ only in the packet identifier patched into them.
- Each connection's writer sends everything queued for it with one flush,
  where it used to flush after every packet.

Most of the CPU time that remains is spent in system calls and in thread
handoffs. These follow from the one-reader-and-one-writer-per-connection
design.

Limits to know about when running many connections:

- **Memory per connection:** each connection has two threads. On ARM64,
  SBCL's garbage collector zeroes the unused part of every thread's control
  stack, so after the first collection each thread holds its whole stack
  (2 MB by default) in memory. That is about 4 MB per connection. To cut it,
  start SBCL with a smaller stack. With `--control-stack-size 256KB` the
  benchmark measured 0.6 MB per connection, and the test suite passes. Hooks
  that recurse deeply may need more.
- **Descriptors on macOS:** SBCL on macOS waits on file descriptors with
  `select(2)`, which fails for descriptors numbered 1024 and above. A broker
  there serves about 1000 connections at most, whatever `ulimit -n` says.
  Linux builds use `poll(2)` and have no such limit.

## Examples

`examples/` has runnable programs for the client, the broker and TLS; see
`examples/README.md`. `make examples` runs them all.

## License

MIT. See LICENSE.
