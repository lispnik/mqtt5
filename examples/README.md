# Examples

Each file is a complete program. Run one from the repository root:

```sh
sbcl --non-interactive --load examples/pubsub.lisp
```

or run them all with `make examples`.

Every example starts its own broker on a free local port, so nothing else
needs to be running. To use a broker you already have, remove the
`with-broker` form and give the client its `:host` and `:port`.

| File                    | Shows                                                                                   |
|-------------------------|-----------------------------------------------------------------------------------------|
| `pubsub.lisp`           | Connect, subscribe, publish at QoS 0 and 1 with properties, `receive-message`           |
| `subscriptions.lisp`    | `:on-message` handler, retained messages and retain handling, No Local, subscription identifiers, shared subscriptions |
| `sessions.lisp`         | Persistent session that queues messages while the client is away, will message, `:on-connect` |
| `request-response.lisp` | A responder and `request`, including a request that times out                           |
| `broker.lisp`           | Broker with authenticate and authorize hooks, capability limits, logging, `broker-publish` |
| `tls.lisp`              | Mutual TLS: cl+ssl broker, pure-tls client, and a client refused for having no certificate |
| `websocket.lisp`        | A broker with TCP and WebSocket listeners, a WebSocket client with a `:handler` subscription, `broker-stats` |
| `persistence.lisp`      | A broker with a file store, stopped while a session holds queued messages, and a second broker that resumes them |
| `bridge.lisp`           | Two brokers joined by a bridge with prefix remapping: readings forwarded out, commands forwarded in, `bridge-status` |

`tls.lisp` loads both TLS systems and needs the `openssl` command to create a
throwaway CA and certificates in the temporary directory.

Each file defines its own package (`mqtt5/examples/<name>`) with a `run`
function and calls it at the end, so you can also load a file at the REPL and
call `run` again.
