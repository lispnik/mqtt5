;;;; broker.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT v5 broker (server).
;;;;
;;;; Threads: one accept thread per listener, a reader and a writer thread per
;;;; connection, and one housekeeping thread (keep alive, will delays, session
;;;; expiry). Broker state -- sessions, subscriptions, retained messages -- is
;;;; guarded by a single broker lock. Packets for a client are queued to its
;;;; writer thread, so a slow subscriber never blocks a publisher.
;;;;
;;;; Sessions and retained messages are held in memory and, with a store
;;;; (see persistence.lisp), recorded as they change so they survive a
;;;; restart.

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; Data

(defstruct (stored-message (:constructor make-stored-message
                               (message &key expires-at origin)))
  message          ; MESSAGE
  expires-at       ; monotonic seconds, or NIL
  origin           ; publishing client id, for No Local
  (id nil)         ; record id in the store while anything stored refers to it
  (refs 0))        ; stored references: deliveries, retained, wills

(defstruct (sub-entry (:constructor make-sub-entry
                          (subscription filter share-name identifier)))
  subscription     ; SUBSCRIPTION as requested (with granted QoS)
  filter           ; filter without the $share/ prefix
  share-name
  identifier)

(defstruct (delivery (:constructor make-delivery (stored qos retain sub-ids)))
  stored qos retain sub-ids
  packet-id
  (state :publish)                    ; :publish (awaiting PUBACK/PUBREC) or :pubrel
  (seq 0)
  (id nil))                           ; record id in the store, if recorded

(defstruct (counters (:constructor make-counters))
  "Cumulative broker statistics (BROKER-STATS). Some are counted outside the
broker lock, by connection threads, so they are words updated atomically."
  (connections-accepted 0 :type sb-ext:word)
  (connections-rejected 0 :type sb-ext:word) ; MAX-PENDING-CONNECTIONS
  (connects 0 :type sb-ext:word)
  (connects-refused 0 :type sb-ext:word)
  (packets-received 0 :type sb-ext:word)
  (packets-sent 0 :type sb-ext:word)
  (bytes-received 0 :type sb-ext:word)
  (bytes-sent 0 :type sb-ext:word)
  (messages-received 0 :type sb-ext:word)    ; PUBLISH packets from clients
  (messages-sent 0 :type sb-ext:word)        ; PUBLISH packets to clients
  (messages-dropped 0 :type sb-ext:word)     ; full queues, oversized for the client
  (quota-refusals 0 :type sb-ext:word)       ; 0x97 and 0x96 answers
  (protocol-errors 0 :type sb-ext:word)
  (keep-alive-timeouts 0 :type sb-ext:word))

(defmacro count-stat (broker name &optional (n 1))
  "Add N to the counter NAME (a COUNTERS slot name) of BROKER."
  `(sb-ext:atomic-incf (,(intern (format nil "COUNTERS-~a" name) '#:mqtt5)
                        (broker-counters ,broker))
                       ,n))

(defstruct (local-subscription (:constructor make-local-subscription
                                  (filter function &optional no-local)))
  "An in-process subscriber made by BROKER-SUBSCRIBE. NO-LOCAL, if set, is an
origin whose messages it does not receive (a bridge's, see bridge.lisp)."
  filter function no-local)

(defstruct (session (:constructor make-session (client-id)))
  client-id
  (subscriptions (make-hash-table :test 'equal)) ; full filter -> sub-entry
  connection
  (expiry-interval 0)
  expires-at
  (next-packet-id 0)
  (next-seq 0)
  (inflight (make-hash-table))                   ; packet id -> delivery
  (pending (make-fifo))                          ; deliveries awaiting quota
  (inbound-qos2 (make-hash-table))               ; packet ids awaiting PUBREL
  will                                           ; STORED-MESSAGE
  (will-delay 0)
  will-at                                        ; when a pending will is due
  ;; Persistence: whether the store has a record of the session, the will
  ;; that record refers to, and whether the session has ended (so a
  ;; connection still running on it records nothing more).
  (logged nil)
  (logged-will nil)
  (ended nil))

(defclass broker ()
  ((listener-specs :initarg :listeners :reader broker-listener-specs)
   (lock :initform (bt:make-recursive-lock "mqtt5 broker") :reader broker-lock)
   (cv :initform (bt:make-condition-variable) :reader broker-cv)
   (sessions :initform (make-hash-table :test 'equal) :reader broker-sessions)
   (trie :initform (make-tnode) :reader broker-trie)
   (retained :initform (make-hash-table :test 'equal) :reader broker-retained)
   (connections :initform (make-hash-table :test 'eq) :reader broker-connections)
   (share-counters :initform (make-hash-table :test 'equal) :reader broker-share-counters)
   ;; LISTENER structures, in the order opened. Changed under the broker lock.
   (listeners :initform nil :accessor broker-listener-list)
   (threads :initform nil :accessor broker-threads)
   (running :initform nil :accessor broker-running)
   ;; Configuration
   (receive-maximum :initarg :receive-maximum :reader broker-receive-maximum)
   (maximum-qos :initarg :maximum-qos :reader broker-maximum-qos)
   (retain-available :initarg :retain-available :reader broker-retain-available)
   (maximum-packet-size :initarg :maximum-packet-size :reader broker-maximum-packet-size)
   (topic-alias-maximum :initarg :topic-alias-maximum :reader broker-topic-alias-maximum)
   (outbound-topic-aliases :initarg :outbound-topic-aliases
                           :reader broker-outbound-topic-aliases)
   (outbound-topic-alias-minimum-length :initarg :outbound-topic-alias-minimum-length
                                        :reader broker-outbound-topic-alias-minimum-length)
   (server-keep-alive :initarg :server-keep-alive :reader broker-server-keep-alive)
   (maximum-session-expiry-interval :initarg :maximum-session-expiry-interval
                                    :reader broker-maximum-session-expiry-interval)
   (wildcard-subscription-available :initarg :wildcard-subscription-available
                                    :reader broker-wildcard-subscription-available)
   (subscription-identifiers-available :initarg :subscription-identifiers-available
                                       :reader broker-subscription-identifiers-available)
   (shared-subscription-available :initarg :shared-subscription-available
                                  :reader broker-shared-subscription-available)
   (response-information :initarg :response-information :reader broker-response-information)
   (max-queued-messages :initarg :max-queued-messages :reader broker-max-queued-messages)
   (connect-timeout :initarg :connect-timeout :reader broker-connect-timeout)
   (authenticate :initarg :authenticate :reader broker-authenticate)
   (enhanced-authenticate :initarg :enhanced-authenticate :reader broker-enhanced-authenticate)
   (authorize-publish :initarg :authorize-publish :reader broker-authorize-publish)
   (authorize-subscribe :initarg :authorize-subscribe :reader broker-authorize-subscribe)
   (max-send-queue :initarg :max-send-queue :reader broker-max-send-queue)
   (on-connect :initarg :on-connect :reader broker-on-connect)
   (on-disconnect :initarg :on-disconnect :reader broker-on-disconnect)
   (on-publish :initarg :on-publish :reader broker-on-publish)
   ;; Server redirection (4.11): a Server Reference every new client is
   ;; refused with, 0x9C (Use another server) or, if permanent, 0x9D.
   (redirect :initarg :redirect :accessor broker-redirect)
   (redirect-permanent :initarg :redirect-permanent :accessor broker-redirect-permanent)
   ;; Resource limits; NIL is unlimited.
   (max-connections :initarg :max-connections :reader broker-max-connections)
   (max-sessions :initarg :max-sessions :reader broker-max-sessions)
   (max-subscriptions :initarg :max-subscriptions :reader broker-max-subscriptions)
   (max-retained-messages :initarg :max-retained-messages :reader broker-max-retained-messages)
   (max-topic-levels :initarg :max-topic-levels :reader broker-max-topic-levels)
   (max-publish-rate :initarg :max-publish-rate :reader broker-max-publish-rate)
   (max-pending-connections :initarg :max-pending-connections
                            :reader broker-max-pending-connections)
   (write-timeout :initarg :write-timeout :reader broker-write-timeout)
   ;; Accepted connections that have not yet completed CONNECT.
   (pending-count :initform 0 :accessor broker-pending-count)
   (pending-warned-at :initform 0 :accessor broker-pending-warned-at)
   ;; In-process subscribers (BROKER-SUBSCRIBE) and the thread that calls them.
   (local-subscriptions :initform '() :accessor broker-local-subscriptions)
   (local-mailbox :initform (make-mailbox) :reader broker-local-mailbox)
   ;; Statistics.
   (counters :initform (make-counters) :reader broker-counters)
   (started-at :initform nil :accessor broker-started-at)
   (sys-interval :initarg :sys-interval :reader broker-sys-interval)
   (sys-published-at :initform 0 :accessor broker-sys-published-at)
   ;; Persistence.
   (store :initarg :store :reader broker-store)
   (on-store-error :initarg :on-store-error :reader broker-on-store-error)
   (next-message-id :initform 0 :accessor broker-next-message-id)
   (next-delivery-id :initform 0 :accessor broker-next-delivery-id)
   (stop-publishes-wills :initform t :accessor broker-stop-publishes-wills)
   ;; Bridges to other brokers (bridge.lisp), started and stopped with the broker.
   (bridges :initarg :bridges :accessor broker-bridge-list))
  (:default-initargs
   :listeners '((:port 1883))
   :receive-maximum 65535
   :maximum-qos 2
   :retain-available t
   :maximum-packet-size 1048576
   :topic-alias-maximum 64
   :outbound-topic-aliases t
   :outbound-topic-alias-minimum-length 4
   :server-keep-alive nil
   :maximum-session-expiry-interval nil
   :wildcard-subscription-available t
   :subscription-identifiers-available t
   :shared-subscription-available t
   :response-information nil
   :max-queued-messages 10000
   :connect-timeout 10
   :authenticate nil
   :enhanced-authenticate nil
   :authorize-publish nil
   :authorize-subscribe nil
   :max-send-queue 10000
   :on-connect nil
   :on-disconnect nil
   :on-publish nil
   :redirect nil
   :redirect-permanent nil
   :max-connections nil
   :max-sessions nil
   :max-subscriptions nil
   :max-retained-messages nil
   :max-topic-levels 128
   :max-publish-rate nil
   :max-pending-connections 1000
   :write-timeout 30
   :sys-interval nil
   :store nil
   :on-store-error nil
   :bridges nil))

(defun make-broker (&rest initargs &key listeners receive-maximum maximum-qos
                                        retain-available maximum-packet-size
                                        topic-alias-maximum server-keep-alive
                                        outbound-topic-aliases
                                        outbound-topic-alias-minimum-length
                                        maximum-session-expiry-interval
                                        wildcard-subscription-available
                                        subscription-identifiers-available
                                        shared-subscription-available response-information
                                        max-queued-messages connect-timeout authenticate
                                        enhanced-authenticate authorize-publish
                                        authorize-subscribe max-send-queue on-connect
                                        on-disconnect on-publish max-connections max-sessions
                                        max-subscriptions max-retained-messages
                                        max-topic-levels max-publish-rate
                                        max-pending-connections write-timeout sys-interval
                                        store on-store-error redirect redirect-permanent bridges)
  "Create a broker. START-BROKER opens its listeners.

LISTENERS   List of listener plists: (:port P [:host H] [:tls TLS-OPTIONS]
            [:websocket PATH] [:allowed-origins ORIGINS] [:trust-proxy BOOL]).
            Port 0 picks a free port (see BROKER-LISTENER-PORT).
            :WEBSOCKET is T (any path) or a path, for MQTT over WebSocket.
            :ALLOWED-ORIGINS, a list of origins such as
            \"https://app.example.com\" or a function of the origin, refuses
            browsers on other sites (403); requests without an Origin header
            are not from browsers and are allowed.
            :TRUST-PROXY takes the client's address from the last
            X-Forwarded-For entry, for a listener behind a reverse proxy.
RECEIVE-MAXIMUM, MAXIMUM-QOS, RETAIN-AVAILABLE, MAXIMUM-PACKET-SIZE,
TOPIC-ALIAS-MAXIMUM, SERVER-KEEP-ALIVE, MAXIMUM-SESSION-EXPIRY-INTERVAL,
WILDCARD-SUBSCRIPTION-AVAILABLE, SUBSCRIPTION-IDENTIFIERS-AVAILABLE,
SHARED-SUBSCRIPTION-AVAILABLE, RESPONSE-INFORMATION
            Server capabilities reported in CONNACK and enforced.
            MAXIMUM-PACKET-SIZE defaults to 1 MiB; NIL accepts the protocol's
            maximum of 256 MiB.
OUTBOUND-TOPIC-ALIASES  When true (the default), PUBLISH packets sent to a
            client that advertised a Topic Alias Maximum use topic aliases:
            the first PUBLISH on a topic assigns an alias, later ones send the
            alias and an empty topic name. When all the client's aliases are
            in use, the least recently used one is reassigned. Aliases belong
            to one network connection and start afresh on each (3.3.2.3.4).
OUTBOUND-TOPIC-ALIAS-MINIMUM-LENGTH  Topics shorter than this many characters
            (default 4) are always sent in full: an alias takes 3 octets.
MAX-QUEUED-MESSAGES  Per-session limit on QoS 1/2 messages waiting for
            delivery; newer messages are dropped beyond it.
MAX-SEND-QUEUE  Per-connection limit on packets waiting to be written. A QoS 0
            message for a subscriber whose queue is full is dropped, so a
            subscriber that stops reading cannot exhaust memory.
CONNECT-TIMEOUT  Seconds a new connection has to complete TLS and CONNECT.
SYS-INTERVAL  If set, every SYS-INTERVAL seconds BROKER-STATS is published as
            retained messages on $SYS/broker/<name>.
MAX-PENDING-CONNECTIONS  Accepted connections still in TLS or CONNECT (default
            1000). Beyond it new connections are closed at once, so a flood of
            connections that never send CONNECT cannot exhaust threads.
WRITE-TIMEOUT  Seconds a send to a client may make no progress before the
            connection is closed (default 30; NIL waits forever). A client
            that stops reading would otherwise hold its connection open.
STORE       Where to keep state across restarts: a store from
            MAKE-FILE-STORE or MAKE-MEMORY-STORE, or NIL (the default) to keep
            everything in memory only. START-BROKER loads it. Sessions with a
            session expiry interval, their subscriptions and QoS 1/2 messages,
            wills, and retained messages (except $SYS ones) are kept. Nothing
            is sent to a client until the state behind it is durable, so a
            PUBACK or PUBREC means the message survives a crash.
ON-STORE-ERROR  (lambda (condition)) when the store fails, for example when
            the disk fills. The broker then keeps running from memory but
            refuses QoS 1/2 PUBLISHes with 0x80 (Unspecified error).
REDIRECT    A Server Reference (4.11), such as \"other.example.com:1883\":
            every client that authenticates is refused with it and 0x9C (Use
            another server), or 0x9D (Server moved) if REDIRECT-PERMANENT. Both
            can be changed with SETF of BROKER-REDIRECT and
            BROKER-REDIRECT-PERMANENT; BROKER-REDIRECT-CLIENTS moves the
            clients already connected.
BRIDGES     Bridges to other brokers: bridges from MAKE-BRIDGE, or lists of
            MAKE-BRIDGE arguments. They connect when the broker starts and
            disconnect when it stops; see MAKE-BRIDGE.

Resource limits (NIL means unlimited). A client that would exceed one gets
reason code 0x97 (Quota exceeded): in CONNACK, SUBACK, or PUBACK/PUBREC; a
QoS 0 PUBLISH has no acknowledgement and is dropped.
MAX-CONNECTIONS  Clients connected at once.
MAX-SESSIONS  Sessions, connected or not; a new client identifier is refused
            beyond it.
MAX-SUBSCRIPTIONS  Subscriptions per session.
MAX-RETAINED-MESSAGES  Retained messages; a PUBLISH that would retain on a new
            topic beyond it is refused (a will's retained copy is not kept).
MAX-TOPIC-LEVELS  Levels in a topic name or filter (default 128).
MAX-PUBLISH-RATE  PUBLISH packets per second per connection, averaged over a
            second; a client exceeding it is disconnected with 0x96 (Message
            rate too high).
BROKER-PUBLISH and BROKER-SUBSCRIBE are not limited.

Hooks:
AUTHENTICATE  (lambda (client-id username password)) -> T to accept, NIL to
            refuse with 0x86, or a reason code. PASSWORD is octets or NIL.
            An optional second value is a plist of CONNACK properties (see
            below).
ENHANCED-AUTHENTICATE  (lambda (client-id method data state)) -> (values
            status response-data new-state [connack-properties]), STATUS one
            of :SUCCESS :CONTINUE :FAIL (or a reason code). STATE starts as
            NIL. CONNACK-PROPERTIES applies to :SUCCESS and to a refusing
            reason code.
            CONNACK properties: :REASON-STRING and :USER-PROPERTIES on any
            CONNACK; :SERVER-REFERENCE with 0x9C or 0x9D, to send the client
            elsewhere (4.11); and on success :SERVER-KEEP-ALIVE,
            :SESSION-EXPIRY-INTERVAL (still capped by
            MAXIMUM-SESSION-EXPIRY-INTERVAL) and :RESPONSE-INFORMATION
            (sent only if the client asked for it). Other properties, or a
            code CONNACK cannot carry, refuse the client with 0x80. A client
            that set Request Problem Information to 0 gets no reason string or
            user properties. CONNECTION-CONNECT-PROPERTIES gives the CONNECT
            packet's properties.
AUTHORIZE-PUBLISH  (lambda (client-id username topic qos retain)) -> boolean.
AUTHORIZE-SUBSCRIBE  (lambda (client-id username filter qos)) -> NIL to deny,
            T to grant, or a maximum QoS to grant.
ON-CONNECT  (lambda (connection)) after a client's CONNACK is sent.
ON-DISCONNECT  (lambda (connection)) when a connected client's connection ends.
ON-PUBLISH  (lambda (connection message)) when a client's PUBLISH is accepted.

While any hook runs, *CONNECTION* is the client's connection; CONNECTION-
readers give its client id, username, peer address and TLS certificate. The
notification hooks run outside the broker lock, on the connection's thread, so
they may call the broker API; errors they signal are logged."
  (declare (ignore listeners receive-maximum maximum-qos retain-available
                   maximum-packet-size topic-alias-maximum server-keep-alive
                   outbound-topic-aliases outbound-topic-alias-minimum-length
                   maximum-session-expiry-interval wildcard-subscription-available
                   subscription-identifiers-available shared-subscription-available
                   response-information max-queued-messages connect-timeout authenticate
                   enhanced-authenticate authorize-publish authorize-subscribe
                   max-send-queue on-connect on-disconnect on-publish max-connections
                   max-sessions max-subscriptions max-retained-messages max-topic-levels
                   max-publish-rate max-pending-connections write-timeout sys-interval
                   store on-store-error redirect-permanent))
  (check-type redirect (or null string))
  (let ((broker (apply #'make-instance 'broker initargs)))
    (setf (broker-bridge-list broker) (mapcar #'ensure-bridge bridges))
    (check-bridge-names (broker-bridge-list broker))
    broker))

(defmacro with-broker-lock ((broker) &body body)
  `(bt:with-recursive-lock-held ((broker-lock ,broker)) ,@body))

(defclass broker-connection ()
  ((broker :initarg :broker :reader conn-broker)
   (transport :initarg :transport :reader conn-transport)
   (session :initform nil :accessor conn-session)
   (client-id :initform nil :accessor conn-client-id)
   (username :initform nil :accessor conn-username)
   (state :initform :connecting :accessor conn-state)
   (keep-alive :initform 0 :accessor conn-keep-alive)
   (last-activity :initform (now) :accessor conn-last-activity)
   (connect-deadline :initarg :connect-deadline :accessor conn-connect-deadline)
   (receive-maximum :initform 65535 :accessor conn-receive-maximum)
   (maximum-packet-size :initform nil :accessor conn-maximum-packet-size)
   (initial-session-expiry :initform 0 :accessor conn-initial-session-expiry)
   (inbound-aliases :initform (make-hash-table) :reader conn-inbound-aliases)
   ;; The client's Topic Alias Maximum from CONNECT, and the outbound alias
   ;; table, which only the writer thread touches.
   (topic-alias-maximum :initform 0 :accessor conn-topic-alias-maximum)
   (outbound-aliases :initform nil :accessor conn-outbound-aliases)
   (outbox :initform (make-mailbox) :reader conn-outbox)
   (writer-thread :initform nil :accessor conn-writer-thread)
   (reader-thread :initform nil :accessor conn-reader-thread)
   (publish-will :initform t :accessor conn-publish-will)
   (auth-method :initform nil :accessor conn-auth-method)
   (auth-state :initform nil :accessor conn-auth-state)
   (peer-address :initform nil :accessor conn-peer-address)
   (peer-port :initform nil :accessor conn-peer-port)
   (peer-certificate :initform nil :accessor conn-peer-certificate)
   (connected-at :initform nil :accessor conn-connected-at)
   ;; From the WebSocket opening handshake, if any.
   (websocket-target :initform nil :accessor conn-websocket-target)
   (websocket-headers :initform nil :accessor conn-websocket-headers)
   ;; Token bucket for MAX-PUBLISH-RATE: tokens left, and when last refilled.
   (publish-tokens :initform nil :accessor conn-publish-tokens)
   (publish-tokens-at :initform 0 :accessor conn-publish-tokens-at)
   ;; Counted in the broker's PENDING-COUNT until CONNECT is accepted.
   (pending :initform t :accessor conn-pending)
   ;; When a requested close is forced if the writer has not finished it.
   (close-deadline :initform nil :accessor conn-close-deadline)
   ;; The CONNECT packet's properties.
   (connect-properties :initform nil :accessor conn-connect-properties)))

(defvar *connection* nil
  "While a broker hook runs, the connection of the client concerned.")

(defun connection-client-id (connection) (conn-client-id connection))
(defun connection-username (connection) (conn-username connection))
(defun connection-peer-address (connection)
  "The client's IP address as a string."
  (conn-peer-address connection))
(defun connection-peer-port (connection) (conn-peer-port connection))
(defun connection-peer-certificate (connection)
  "The client's TLS certificate as a PEER-CERTIFICATE, or NIL."
  (conn-peer-certificate connection))
(defun connection-websocket-target (connection)
  "For a client connected over WebSocket, the request target of its opening
handshake: the path and any query string, as in \"/mqtt?token=abc\". NIL for
other clients."
  (conn-websocket-target connection))
(defun connection-websocket-headers (connection)
  "For a client connected over WebSocket, the headers of its opening
handshake as an alist of (lowercase-name . value); repeated headers are
joined with commas."
  (conn-websocket-headers connection))
(defun connection-websocket-header (connection name)
  "The value of the opening handshake's header NAME (any case), or NIL."
  (cdr (assoc name (conn-websocket-headers connection) :test #'string-equal)))
(defun connection-connected-at (connection)
  "When the client's CONNECT was accepted, as a universal time, or NIL."
  (conn-connected-at connection))

(defun connection-connect-properties (connection)
  "The properties of the client's CONNECT packet, as a plist: for example
:REQUEST-RESPONSE-INFORMATION, :SESSION-EXPIRY-INTERVAL or :USER-PROPERTIES."
  (conn-connect-properties connection))

(defun call-hook (name fn &rest args)
  "Call a user hook, logging rather than propagating its errors."
  (when fn
    (handler-case (apply fn args)
      (error (e) (log-event :error "broker ~(~a~) hook: ~a" name e)))))

(defun call-policy-hook (name fn &rest args)
  "Call an authentication or authorization hook. An error it signals is logged
and returned as :ERROR, which callers answer with 0x80 (Unspecified error)
rather than dropping the connection unexplained."
  (handler-case (apply fn args)
    (error (e)
      (log-event :error "broker ~(~a~) hook: ~a" name e)
      :error)))

(defmethod print-object ((c broker-connection) stream)
  (print-unreadable-object (c stream :type t :identity t)
    (format stream "~s ~(~a~)" (conn-client-id c) (conn-state c))))

;;; Internal signal: the connection should end now (after any queued packets).
(define-condition end-connection (condition)
  ((reason-code :initarg :reason-code :initform nil :reader end-reason-code)))

;;; ------------------------------------------------------------------
;;; Sending to a connection

(defstruct (gated (:constructor make-gated (lsn item)))
  "An outgoing item that waits until the store's record LSN is durable."
  lsn item)

(defun conn-send (conn packet-or-octets)
  "Queue PACKET-OR-OCTETS (or :CLOSE) for the connection's writer. With a
store, the writer holds it until every record appended so far is durable: a
packet never reports state that a crash could still lose. A CONNACK or
DISCONNECT loses what the client does not want (FIT-FOR-CLIENT)."
  (when (typep packet-or-octets '(or connack-packet disconnect-packet))
    (fit-for-client conn packet-or-octets))
  (let* ((store (broker-store (conn-broker conn)))
         (lsn (and store (store-pending-lsn store))))
    (mailbox-put (conn-outbox conn)
                 (if lsn (make-gated lsn packet-or-octets) packet-or-octets))))

;;; Outbound topic aliases (3.3.2.3.4). An alias is per network connection,
;;; so they are assigned by the connection's writer thread, in the order
;;; packets go out; the table goes with the connection and a new connection
;;; (even one resuming the session) starts with none (MQTT-3.3.2-7). The queued
;;; packet is built for this send only and is never changed: the writer
;;; encodes a copy that carries the alias.

(defstruct (aliasable (:constructor make-aliasable (packet octets)))
  "A PUBLISH queued for a client that accepts topic aliases, with its encoding
in full."
  packet octets)

(defstruct (alias-node (:constructor make-alias-node (&optional topic alias)))
  topic alias prev next)

(defstruct (alias-table (:constructor %make-alias-table))
  (maximum 0 :type (integer 0 65535))
  (count 0 :type (integer 0 65535))
  (by-topic (make-hash-table :test 'equal))
  ;; Sentinel of a circular list, most recently used first.
  (lru nil))

(defun make-alias-table (maximum)
  (let ((sentinel (make-alias-node)))
    (setf (alias-node-prev sentinel) sentinel
          (alias-node-next sentinel) sentinel)
    (%make-alias-table :maximum maximum :lru sentinel)))

(defun alias-node-unlink (node)
  (setf (alias-node-next (alias-node-prev node)) (alias-node-next node)
        (alias-node-prev (alias-node-next node)) (alias-node-prev node)))

(defun alias-node-push (table node)
  (let ((sentinel (alias-table-lru table)))
    (setf (alias-node-prev node) sentinel
          (alias-node-next node) (alias-node-next sentinel)
          (alias-node-prev (alias-node-next sentinel)) node
          (alias-node-next sentinel) node)))

(defun alias-table-lookup (table topic)
  "The alias TOPIC is mapped to, marking it most recently used, or NIL."
  (let ((node (gethash topic (alias-table-by-topic table))))
    (when node
      (alias-node-unlink node)
      (alias-node-push table node)
      (alias-node-alias node))))

(defun alias-table-next-alias (table)
  "The alias a new topic would get: an unused one while there are any, else
the least recently used one."
  (if (< (alias-table-count table) (alias-table-maximum table))
      (1+ (alias-table-count table))
      (alias-node-alias (alias-node-prev (alias-table-lru table)))))

(defun alias-table-assign (table topic alias)
  "Map TOPIC to ALIAS, the value ALIAS-TABLE-NEXT-ALIAS returned."
  (if (< (alias-table-count table) (alias-table-maximum table))
      (incf (alias-table-count table))
      (let ((victim (alias-node-prev (alias-table-lru table))))
        (alias-node-unlink victim)
        (remhash (alias-node-topic victim) (alias-table-by-topic table))))
  (let ((node (make-alias-node topic alias)))
    (setf (gethash topic (alias-table-by-topic table)) node)
    (alias-node-push table node)))

(defun publish-with-alias (packet topic alias)
  (make-instance 'publish-packet
                 :topic topic
                 :payload (packet-payload packet)
                 :qos (packet-qos packet)
                 :retain (packet-retain packet)
                 :dup (packet-dup packet)
                 :id (packet-id packet)
                 :properties (list* :topic-alias alias (packet-properties packet))))

(defun aliased-octets (conn item)
  "Encode ITEM for CONN, using a topic alias where the client accepts them.
Writer thread only."
  (let* ((packet (aliasable-packet item))
         (topic (packet-topic packet))
         (table (or (conn-outbound-aliases conn)
                    (setf (conn-outbound-aliases conn)
                          (make-alias-table (conn-topic-alias-maximum conn)))))
         (known (alias-table-lookup table topic)))
    (if known
        ;; Alias alone, empty topic: always smaller than the full packet.
        (encode-packet (publish-with-alias packet "" known))
        ;; Assigning an alias adds 3 octets, which could take a packet that
        ;; just fit past the client's maximum packet size (3.1.2.11.4); then
        ;; send it in full and leave the table as it was.
        (let* ((alias (alias-table-next-alias table))
               (octets (encode-packet (publish-with-alias packet topic alias)))
               (limit (conn-maximum-packet-size conn)))
          (if (and limit (> (length octets) limit))
              (aliasable-octets item)
              (progn (alias-table-assign table topic alias)
                     octets))))))

(defun use-outbound-alias-p (conn topic)
  "True if a PUBLISH on TOPIC to CONN should go through the alias table. A
client that sent no Topic Alias Maximum, or 0, gets none (MQTT-3.1.2-27)."
  (let ((broker (conn-broker conn)))
    (and (plusp (conn-topic-alias-maximum conn))
         (broker-outbound-topic-aliases broker)
         (>= (length topic) (broker-outbound-topic-alias-minimum-length broker)))))

(defparameter +close-grace+ 2
  "Seconds a connection being closed has to flush its queue. Its writer may be
blocked on a client that has stopped reading; housekeeping then shuts the
connection down.")

(defun conn-close (conn &optional reason-code)
  "Queue an optional DISCONNECT and then close the connection."
  (when reason-code
    (conn-send conn (make-instance 'disconnect-packet :reason-code reason-code)))
  (setf (conn-state conn) :closing)
  (unless (conn-close-deadline conn)
    (setf (conn-close-deadline conn) (+ (now) +close-grace+)))
  (conn-send conn :close))

(defun release-pending (broker conn)
  "CONN no longer counts as pending. Broker lock held."
  (when (conn-pending conn)
    (setf (conn-pending conn) nil)
    (decf (broker-pending-count broker))))

(defun write-batch (conn items)
  "Write ITEMS, taken from the outbox in order, flushing as few times as
possible. Returns :CLOSE after a :CLOSE item, NIL if the connection must end
(a failed write or store), else T."
  (let* ((broker (conn-broker conn))
         (tr (conn-transport conn))
         (out '())                      ; octets to write, newest first
         (durable 0))                   ; LSN known durable in this batch
    (flet ((send ()
             (when out
               (let ((list (nreverse out)))
                 (setf out '())
                 (transport-send-octets-list tr list)
                 (count-stat broker packets-sent (length list))
                 (count-stat broker bytes-sent (reduce #'+ list :key #'length))))))
      (handler-case
          (loop for (item . rest) on items
                do (when (gated-p item)
                     (when (> (gated-lsn item) durable)
                       ;; What is ready goes out first. Then one wait covers
                       ;; every gated item in the batch: the store commits
                       ;; them together.
                       (send)
                       (let ((lsn (loop for i in (cons item rest)
                                        when (gated-p i) maximize (gated-lsn i))))
                         ;; If the store failed the state behind this packet
                         ;; may be lost: end the connection rather than
                         ;; acknowledge it.
                         (unless (store-wait (broker-store broker) lsn)
                           (return-from write-batch nil))
                         (setf durable lsn)))
                     (setf item (gated-item item)))
                   (when (eq item :close)
                     (send)
                     (return-from write-batch :close))
                   (push (etypecase item
                           (packet (encode-packet item))
                           (aliasable (aliased-octets conn item))
                           (vector item))
                         out)
                finally (send))
        (error () (return-from write-batch nil))))
    t))

(defun writer-loop (conn)
  (let ((tr (conn-transport conn))
        (outbox (conn-outbox conn)))
    (loop
      ;; Everything queued goes out together: under load, many packets
      ;; share one flush (one system call) instead of one each.
      (let ((items (cons (mailbox-get outbox) (mailbox-drain outbox))))
        (case (write-batch conn items)
          (:close
           ;; Over WebSocket, send a Close frame and let the reader wait for
           ;; the client's answer, so the client sees a clean close rather
           ;; than a dropped connection (RFC 6455 7.1.1). The close deadline
           ;; bounds the wait.
           (transport-begin-close tr)
           (return-from writer-loop))
          ((nil) (return)))))
    (transport-shutdown tr)))

;;; ------------------------------------------------------------------
;;; Delivery to sessions (broker lock held)

(defun remaining-expiry (stored)
  (let ((at (stored-message-expires-at stored)))
    (when at (ceiling (- at (now))))))

(defun expired-p (stored)
  (let ((r (remaining-expiry stored)))
    (and r (<= r 0))))

(defun build-outgoing-publish (delivery &key dup
                                         (remaining (remaining-expiry
                                                     (delivery-stored delivery))))
  (let* ((stored (delivery-stored delivery))
         (msg (stored-message-message stored))
         (props (loop for (k v) on (message-properties msg) by #'cddr
                      when (member k '(:payload-format-indicator :content-type
                                       :response-topic :correlation-data :user-properties))
                        append (list k v))))
    (when remaining
      (setf props (list* :message-expiry-interval (max remaining 1) props)))
    (when (delivery-sub-ids delivery)
      (setf props (list* :subscription-identifiers (delivery-sub-ids delivery) props)))
    (make-instance 'publish-packet
                   :topic (message-topic msg)
                   :payload (message-payload msg)
                   :qos (delivery-qos delivery)
                   :retain (delivery-retain delivery)
                   :dup (and dup (plusp (delivery-qos delivery)))
                   :id (delivery-packet-id delivery)
                   :properties props)))

;;; Encoding once per message. ROUTE-MESSAGE binds *PUBLISH-ENCODINGS*, and
;;; subscribers that get the same packet share one encoding: QoS 0 copies are
;;; the same octet vector (writers only read it), and QoS 1/2 copies are that
;;; vector copied with their own packet identifier patched in. What differs
;;; between the copies -- the message, QoS, retain flag, subscription
;;; identifiers and remaining expiry -- is the key; a PUBLISH with anything
;;; else specific to the connection must not be shared.

(defvar *publish-encodings* nil
  "While ROUTE-MESSAGE runs, a cell holding a short list of (key . octets).")

(defconstant +publish-encodings-kept+ 8
  "Encodings *PUBLISH-ENCODINGS* keeps. Subscribers whose subscription
identifiers all differ share nothing; a short list keeps them cheap.")

(defun publish-packet-id-offset (octets)
  "Where the packet identifier is in an encoded QoS 1/2 PUBLISH: after the
fixed header and the topic name (3.3.2)."
  (let* ((header (1+ (loop for i from 1
                           while (logbitp 7 (aref octets i))
                           finally (return i))))
         (topic-length (logior (ash (aref octets header) 8) (aref octets (1+ header)))))
    (+ header 2 topic-length)))

(defun shared-publish-octets (delivery)
  "DELIVERY's PUBLISH, encoded once for every subscriber that gets the same
packet (see *PUBLISH-ENCODINGS*)."
  (let* ((cell *publish-encodings*)
         (stored (delivery-stored delivery))
         (qos (delivery-qos delivery))
         (retain (and (delivery-retain delivery) t))
         (ids (delivery-sub-ids delivery))
         (remaining (remaining-expiry stored))
         (entry (find-if (lambda (e)
                           (destructuring-bind (s q r i x) (car e)
                             (and (eq s stored) (eql q qos) (eq r retain)
                                  (equal i ids) (eql x remaining))))
                         (car cell)))
         (octets (if entry
                     (cdr entry)
                     (let ((octets (encode-packet
                                    (build-outgoing-publish delivery :remaining remaining))))
                       (push (cons (list stored qos retain ids remaining) octets) (car cell))
                       (when (> (length (car cell)) +publish-encodings-kept+)
                         (setf (car cell) (subseq (car cell) 0 +publish-encodings-kept+)))
                       octets))))
    (if (zerop qos)
        octets
        (let ((copy (copy-seq octets))
              (offset (publish-packet-id-offset octets))
              (id (delivery-packet-id delivery)))
          (setf (aref copy offset) (ldb (byte 8 8) id)
                (aref copy (1+ offset)) (ldb (byte 8 0) id))
          copy))))

(defun send-delivery (conn delivery &key dup)
  "Encode and queue DELIVERY. Returns NIL if the packet exceeds the client's
maximum packet size, in which case it is discarded (3.1.2.11.4). The size is
that of the packet in full: a topic alias, applied later by the writer, never
makes it larger than that."
  (let* ((octets (if (and *publish-encodings* (not dup))
                     (shared-publish-octets delivery)
                     (encode-packet (build-outgoing-publish delivery :dup dup))))
         (limit (conn-maximum-packet-size conn)))
    (if (and limit (> (length octets) limit))
        (progn
          (log-event :info "discarding ~d-byte message for ~a (limit ~d)"
                     (length octets) (conn-client-id conn) limit)
          (count-stat (conn-broker conn) messages-dropped)
          nil)
        (progn (conn-send conn (if (use-outbound-alias-p
                                    conn (message-topic
                                          (stored-message-message (delivery-stored delivery))))
                                   ;; The writer re-encodes it with an alias,
                                   ;; outside the broker lock; OCTETS (perhaps
                                   ;; shared) is the fallback and is never
                                   ;; changed.
                                   (make-aliasable (build-outgoing-publish delivery :dup dup)
                                                   octets)
                                   octets))
               (count-stat (conn-broker conn) messages-sent)
               t))))

(defun session-allocate-packet-id (session)
  (let ((inflight (session-inflight session)))
    (loop
      (let ((id (1+ (mod (session-next-packet-id session) 65535))))
        (setf (session-next-packet-id session) id)
        (unless (gethash id inflight)
          (return id))))))

(defun live-connection (session)
  (let ((conn (session-connection session)))
    (and conn (eq (conn-state conn) :connected) conn)))

(defun pump-session (session)
  "Move pending QoS 1/2 deliveries into flight while the client's receive
maximum allows."
  (let* ((conn (live-connection session))
         (broker (and conn (conn-broker conn))))
    (when conn
      (loop while (and (< (hash-table-count (session-inflight session))
                          (conn-receive-maximum conn))
                       (< (hash-table-count (session-inflight session)) 65535)
                       (not (fifo-empty-p (session-pending session))))
            do (let ((d (fifo-pop (session-pending session))))
                 (if (expired-p (delivery-stored d))
                     (drop-delivery broker d)
                     (progn
                       (setf (delivery-packet-id d) (session-allocate-packet-id session)
                             (delivery-seq d) (incf (session-next-seq session)))
                       (setf (gethash (delivery-packet-id d) (session-inflight session)) d)
                       (persist-delivery-sent broker d)
                       (unless (send-delivery conn d)
                         (remhash (delivery-packet-id d) (session-inflight session))
                         (drop-delivery broker d)))))))))

(defun session-enqueue (broker session stored qos retain sub-ids)
  (when (expired-p stored)
    (return-from session-enqueue nil))
  (let ((d (make-delivery stored qos retain sub-ids))
        (conn (live-connection session)))
    (if (zerop qos)
        (when conn
          (if (>= (mailbox-count (conn-outbox conn)) (broker-max-send-queue broker))
              (progn
                (log-event :warn "send queue full for ~a; dropping QoS 0 message on ~s"
                           (session-client-id session)
                           (message-topic (stored-message-message stored)))
                (count-stat broker messages-dropped))
              (send-delivery conn d)))
        (progn
          (if (>= (fifo-count (session-pending session)) (broker-max-queued-messages broker))
              (progn
                (log-event :warn "queue full for ~a; dropping message on ~s"
                           (session-client-id session)
                           (message-topic (stored-message-message stored)))
                (count-stat broker messages-dropped))
              (progn (fifo-push (session-pending session) d)
                     (persist-delivery broker session d)))
          (pump-session session)))
    t))

(defun choose-shared-member (broker key group)
  "Round-robin over the group's members, preferring connected sessions."
  (let* ((members (sort (loop for cid being the hash-keys of group collect cid) #'string<))
         (online (remove-if-not (lambda (cid)
                                  (let ((s (gethash cid (broker-sessions broker))))
                                    (and s (live-connection s))))
                                members))
         (pool (or online members)))
    (when pool
      (let ((n (incf (gethash key (broker-share-counters broker) -1))))
        (nth (mod n (length pool)) pool)))))

(defun route-message (broker stored)
  "Deliver STORED to every matching subscription. Returns the number of
subscriptions it went to. Broker lock held."
  (let ((topic (message-topic (stored-message-message stored)))
        (origin (stored-message-origin stored))
        (count 0)
        (*publish-encodings* (list '())))
    (multiple-value-bind (plain shared plain-nodes) (trie-match (broker-trie broker) topic)
      (flet ((deliver (cid entries)
               (let ((session (gethash cid (broker-sessions broker))))
                 (when session
                   (incf count)
                   (deliver-to-session broker session stored entries))))
             (wanted-p (cid entry)
               (not (and (subscription-no-local (sub-entry-subscription entry))
                         (equal cid origin)))))
        (if (<= plain-nodes 1)
            ;; From one trie node, so one entry per client: nothing to merge.
            (loop for (cid . entry) in plain
                  do (when (wanted-p cid entry)
                       (deliver cid (list entry))))
            (let ((per-client (make-hash-table :test 'equal)))
              (loop for (cid . entry) in plain
                    do (when (wanted-p cid entry)
                         (push entry (gethash cid per-client))))
              (maphash #'deliver per-client))))
      (loop for ((name . node) . group) in shared
            do (let ((cid (choose-shared-member broker (list name node) group)))
                 (when cid
                   (let ((session (gethash cid (broker-sessions broker))))
                     (when session
                       (incf count)
                       (deliver-to-session broker session stored
                                           (list (gethash cid group)))))))))
    ;; In-process subscribers, called on the broker's local delivery thread.
    (dolist (ls (broker-local-subscriptions broker))
      (when (and (topic-matches-p (local-subscription-filter ls) topic)
                 (not (and origin (equal origin (local-subscription-no-local ls)))))
        (incf count)
        (mailbox-put (broker-local-mailbox broker)
                     (cons ls (stored-message-message stored)))))
    count))

(defun deliver-to-session (broker session stored entries)
  "One copy per session for overlapping subscriptions: the highest granted QoS
and all subscription identifiers (3.3.4)."
  (let* ((msg (stored-message-message stored))
         (sub-qos (reduce #'max entries :key (lambda (e) (subscription-qos
                                                          (sub-entry-subscription e)))))
         (qos (min (message-qos msg) sub-qos))
         (retain (and (message-retain msg)
                      (some (lambda (e) (subscription-retain-as-published
                                         (sub-entry-subscription e)))
                            entries)))
         (ids (sort (remove nil (mapcar #'sub-entry-identifier entries)) #'<)))
    (session-enqueue broker session stored qos retain ids)))

(defun retained-quota-exceeded-p (broker topic payload)
  "True if retaining PAYLOAD on TOPIC would take the broker past
MAX-RETAINED-MESSAGES. Replacing or deleting a retained message never does."
  (let ((max (broker-max-retained-messages broker)))
    (and max
         (plusp (length payload))
         (not (nth-value 1 (gethash topic (broker-retained broker))))
         (>= (hash-table-count (broker-retained broker)) max))))

(defun store-retained (broker stored)
  "Retain STORED, or delete the retained message for an empty payload. A
client's message (one with an origin) is not retained past
MAX-RETAINED-MESSAGES; client PUBLISHes are refused before reaching here, so
that leaves wills."
  (let* ((msg (stored-message-message stored))
         (topic (message-topic msg)))
    (cond ((zerop (length (message-payload msg)))
           (set-retained broker topic nil))
          ((and (stored-message-origin stored)
                (retained-quota-exceeded-p broker topic (message-payload msg)))
           (log-event :warn "retained message limit reached; not retaining ~s" topic))
          (t (set-retained broker topic stored)))))

(defun publish-stored (broker stored)
  "Retain (if flagged) and route. Broker lock held."
  (when (message-retain (stored-message-message stored))
    (store-retained broker stored))
  (route-message broker stored))

;;; ------------------------------------------------------------------
;;; Session lifecycle (broker lock held)

(defun publish-will (broker session)
  (let ((will (session-will session)))
    (setf (session-will session) nil
          (session-will-at session) nil)
    (persist-session broker session)
    (when will
      (log-event :info "publishing will of ~a to ~s" (session-client-id session)
                 (message-topic (stored-message-message will)))
      ;; Expiry counts from when the will is published. A copy, since the
      ;; store's record of the will has no expiry.
      (let ((interval (getf (message-properties (stored-message-message will))
                            :message-expiry-interval))
            (will (copy-stored-message will)))
        (setf (stored-message-expires-at will) (and interval (+ (now) interval))
              (stored-message-id will) nil
              (stored-message-refs will) 0)
        (publish-stored broker will)))))

(defun end-session (broker session)
  (when (session-will-at session)
    (publish-will broker session))
  (maphash (lambda (filter entry)
             (declare (ignore filter))
             (trie-remove (broker-trie broker) (sub-entry-filter entry)
                          (session-client-id session)
                          :share-name (sub-entry-share-name entry)))
           (session-subscriptions session))
  (when (eq (gethash (session-client-id session) (broker-sessions broker)) session)
    (remhash (session-client-id session) (broker-sessions broker)))
  (persist-session-end broker session)
  (log-event :debug "session ~a ended" (session-client-id session)))

(defun detach-connection (broker conn)
  "The connection is gone; update its session. Broker lock held."
  (remhash conn (broker-connections broker))
  (let ((session (conn-session conn)))
    (when (and session (eq (session-connection session) conn))
      (setf (session-connection session) nil)
      ;; A broker with a store that is stopping keeps wills and sessions, as
      ;; a crash would: they are published and ended after it restarts.
      (let ((keep (and (broker-store broker)
                       (not (broker-running broker))
                       (not (broker-stop-publishes-wills broker)))))
        (cond ((not (and (conn-publish-will conn) (session-will session)))
               (setf (session-will session) nil))
              ((or keep (plusp (session-will-delay session)))
               (setf (session-will-at session) (+ (now) (session-will-delay session))))
              (t (publish-will broker session)))
        (let ((interval (session-expiry-interval session)))
          (cond ((and (zerop interval) (not keep)) (end-session broker session))
                (t (setf (session-expires-at session)
                         (if (= interval #xFFFFFFFF) nil (+ (now) interval)))
                   (persist-session broker session))))))))

;;; ------------------------------------------------------------------
;;; CONNECT

(defun refuse (conn reason-code &optional reason-string)
  (refuse-with conn reason-code (when reason-string (list :reason-string reason-string))))

(defun problem-information-allowed-p (conn)
  "False if the client set Request Problem Information to 0. The spec lets a
server still send a Reason String and User Properties in CONNACK and DISCONNECT
(MQTT-3.1.2-29), but the client said it does not want them, so we leave them
out."
  (not (eql 0 (getf (conn-connect-properties conn) :request-problem-information))))

(defun fit-for-client (conn packet)
  "Leave out of PACKET (a CONNACK or DISCONNECT) what the client does not
want: the Reason String and User Properties if it asked for no problem
information, and otherwise the Reason String, then the User Properties, if the
packet would exceed the client's Maximum Packet Size (MQTT-3.2.2-19,
MQTT-3.2.2-20, MQTT-3.14.2-3, MQTT-3.14.2-4). Returns PACKET."
  (let ((max (getf (conn-connect-properties conn) :maximum-packet-size)))
    (flet ((drop (key)
             (setf (packet-properties packet) (plist-remove (packet-properties packet) key))))
      (unless (problem-information-allowed-p conn)
        (drop :reason-string)
        (drop :user-properties))
      (when max
        (dolist (key '(:reason-string :user-properties))
          (when (> (length (encode-packet packet)) max)
            (drop key))))))
  packet)

(defun refuse-with (conn reason-code properties)
  "Refuse the CONNECT with a CONNACK carrying REASON-CODE and PROPERTIES, then
end the connection."
  (let ((broker (conn-broker conn)))
    (count-stat broker connects-refused)
    (when (= reason-code #x97) (count-stat broker quota-refusals)))
  (conn-send conn (make-instance 'connack-packet :reason-code reason-code
                                                 :properties properties))
  (error 'end-connection :reason-code reason-code))

(defun redirect-code-p (code)
  "0x9C (Use another server) and 0x9D (Server moved), the reason codes that
send a client to the server a Server Reference names (4.11)."
  (member code '(#x9C #x9D)))

(defun check-hook-connack-properties (properties reason-code)
  "Check the CONNACK PROPERTIES an authentication hook returned with
REASON-CODE, and return them. Hooks may add a Reason String and User
Properties to any CONNACK, a Server Reference to a 0x9C or 0x9D refusal (4.11),
and to a successful CONNACK a Server Keep Alive (3.2.2.3.14), Session Expiry
Interval (3.2.2.3.2) or Response Information (3.2.2.3.15). The broker sets the
rest itself: the Assigned Client Identifier, the capabilities it enforces, and
the authentication properties."
  (flet ((bad (control &rest args)
           (error 'mqtt-error
                  :message (format nil "CONNACK properties from a hook: ~?" control args))))
    (unless (and (listp properties) (evenp (length properties)))
      (bad "not a property list: ~s" properties))
    (loop for (key value) on properties by #'cddr
          do (case key
               ((:reason-string :response-information :server-reference)
                (unless (stringp value) (bad "~s is not a string: ~s" key value)))
               (:user-properties
                (unless (and (listp value)
                             (every (lambda (pair)
                                      (and (consp pair) (stringp (car pair))
                                           (stringp (cdr pair))))
                                    value))
                  (bad "~s is not a list of (name . value) strings: ~s" key value)))
               (:server-keep-alive
                (unless (typep value '(integer 0 65535)) (bad "bad ~s: ~s" key value)))
               (:session-expiry-interval
                (unless (typep value '(integer 0 #xFFFFFFFF)) (bad "bad ~s: ~s" key value)))
               (t (bad "~s may not be set by a hook" key)))
             (when (and (reason-code-error-p reason-code)
                        (member key '(:response-information :server-keep-alive
                                      :session-expiry-interval)))
               (bad "~s on a refusal" key))
             (when (and (eq key :server-reference) (not (redirect-code-p reason-code)))
               ;; The Server Reference goes with 0x9C or 0x9D (4.11).
               (bad ":server-reference with reason code 0x~2,'0x" reason-code)))
    ;; Anything left that cannot be encoded, such as a string over 65535
    ;; bytes or one with U+0000 (1.5.4).
    (handler-case (encode-packet (make-instance 'connack-packet :reason-code reason-code
                                                                :properties properties))
      (error (e) (bad "~a" e)))
    properties))

(defun hook-refusal (conn reason-code properties)
  "Refuse with REASON-CODE and PROPERTIES from an authentication hook. A code
CONNACK cannot carry (3.2.2.2) or bad properties are the hook's error and get
0x80 (Unspecified error)."
  (unless (valid-reason-code-p reason-code :connack)
    (log-event :error "broker authentication hook: 0x~2,'0x is not a CONNACK reason code"
               reason-code)
    (refuse conn #x80))
  (refuse-with conn reason-code
               (handler-case (check-hook-connack-properties properties reason-code)
                 ;; Also a type error, from a dotted list.
                 (error (e)
                   (log-event :error "broker authentication hook: ~a" e)
                   (refuse conn #x80)))))

(defun hook-acceptance (conn properties)
  "PROPERTIES from an authentication hook that accepted the client, checked.
Bad properties refuse the client with 0x80 (Unspecified error)."
  (handler-case (check-hook-connack-properties properties #x00)
    (error (e)
      (log-event :error "broker authentication hook: ~a" e)
      (refuse conn #x80))))

(defun run-enhanced-auth (conn client-id method data)
  "Drive an enhanced authentication exchange during CONNECT. Returns the
response data for the CONNACK and the hook's CONNACK properties."
  (let ((fn (broker-enhanced-authenticate (conn-broker conn)))
        (state nil))
    (unless fn (refuse conn #x8C))
    (loop
      (multiple-value-bind (status out new-state connack-properties)
          (call-policy-hook :enhanced-authenticate fn client-id method data state)
        (setf state new-state)
        (case status
          (:success
           (setf (conn-auth-state conn) state)
           (return (values out (hook-acceptance conn connack-properties))))
          (:error (refuse conn #x80))
          (:continue
           (conn-send conn (make-instance 'auth-packet
                                          :reason-code #x18
                                          :properties (list* :authentication-method method
                                                             (when out
                                                               (list :authentication-data
                                                                     (payload-octets out))))))
           (let ((p (transport-read-packet (conn-transport conn)
                                           :maximum-packet-size
                                           (broker-maximum-packet-size (conn-broker conn)))))
             (unless (and (typep p 'auth-packet) (= (packet-reason-code p) #x18)
                          (equal (getf (packet-properties p) :authentication-method) method))
               (refuse conn #x82))
             (setf data (getf (packet-properties p) :authentication-data))))
          (t (if (and (integerp status) (reason-code-error-p status))
                 (hook-refusal conn status connack-properties)
                 (refuse conn #x87))))))))

(defun will-from-connect (p)
  (when (connect-will-topic p)
    (let* ((props (connect-will-properties p))
           (msg (make-message :topic (connect-will-topic p)
                              :payload (connect-will-payload p)
                              :qos (connect-will-qos p)
                              :retain (connect-will-retain p)
                              :properties (plist-remove props :will-delay-interval))))
      (values (make-stored-message msg :origin (connect-client-id p))
              (getf props :will-delay-interval 0)))))

(defun too-many-levels-p (broker topic)
  (let ((max (broker-max-topic-levels broker)))
    (and max (> (topic-level-count topic) max))))

(defun connected-count (broker)
  "Connections that have completed CONNECT. Broker lock held."
  (loop for c being the hash-keys of (broker-connections broker)
        count (eq (conn-state c) :connected)))

(defun check-publish-rate (conn)
  "Disconnect with 0x96 (Message rate too high) a client publishing faster
than MAX-PUBLISH-RATE. A token bucket holding one second's worth of PUBLISHes
allows short bursts."
  (let ((rate (broker-max-publish-rate (conn-broker conn))))
    (when rate
      (let* ((now (now))
             (tokens (min rate (+ (or (conn-publish-tokens conn) rate)
                                  (* rate (- now (conn-publish-tokens-at conn)))))))
        (setf (conn-publish-tokens-at conn) now)
        (when (< tokens 1)
          (count-stat (conn-broker conn) quota-refusals)
          (violation #x96 "more than ~d PUBLISH packets per second" rate))
        (setf (conn-publish-tokens conn) (1- tokens))))))

(defun accept-connect (conn p)
  (let* ((broker (conn-broker conn))
         (props (packet-properties p))
         (client-id (connect-client-id p))
         (assigned nil)
         (method (getf props :authentication-method))
         (auth-out nil)
         ;; CONNACK properties from the authentication hook.
         (extra nil))
    (when (zerop (length client-id))
      (setf client-id (format nil "auto-~a" (random-hex 16))
            assigned t))
    (setf (conn-client-id conn) client-id
          (conn-username conn) (connect-username p)
          (conn-connect-properties conn) props)
    ;; Authentication
    (if method
        (progn
          (setf (conn-auth-method conn) method)
          (multiple-value-setq (auth-out extra)
            (run-enhanced-auth conn client-id method (getf props :authentication-data))))
        (let ((fn (broker-authenticate broker)))
          (when fn
            (multiple-value-bind (r connack-properties)
                (call-policy-hook :authenticate fn client-id (connect-username p)
                                  (connect-password p))
              (cond ((eq r :error) (refuse conn #x80))
                    ((not r) (hook-refusal conn #x86 connack-properties))
                    ((reason-code-error-p r) (hook-refusal conn r connack-properties))
                    (t (setf extra (hook-acceptance conn connack-properties))))))))
    ;; Server redirection (4.11), after authentication so that only clients
    ;; this broker accepts learn where to go.
    (let ((reference (broker-redirect broker)))
      (when reference
        (refuse-with conn (if (broker-redirect-permanent broker) #x9D #x9C)
                     (list :server-reference reference))))
    ;; Will
    (when (connect-will-topic p)
      (unless (valid-topic-name-p (connect-will-topic p)) (refuse conn #x90))
      (when (too-many-levels-p broker (connect-will-topic p)) (refuse conn #x97))
      (when (> (connect-will-qos p) (broker-maximum-qos broker)) (refuse conn #x9B))
      (when (and (connect-will-retain p) (not (broker-retain-available broker)))
        (refuse conn #x9A))
      (let ((authz (broker-authorize-publish broker)))
        (when authz
          (case (call-policy-hook :authorize-publish authz client-id (connect-username p)
                                  (connect-will-topic p) (connect-will-qos p)
                                  (connect-will-retain p))
            (:error (refuse conn #x80))
            ((nil) (refuse conn #x87))))))
    ;; Negotiated parameters
    (let* ((requested-expiry (getf props :session-expiry-interval 0))
           (max-expiry (broker-maximum-session-expiry-interval broker))
           (capped-expiry (if max-expiry (min requested-expiry max-expiry) requested-expiry))
           (expiry (let ((e (getf extra :session-expiry-interval capped-expiry)))
                     (if max-expiry (min e max-expiry) e)))
           (server-ka (getf extra :server-keep-alive (broker-server-keep-alive broker)))
           (keep-alive (or server-ka (connect-keep-alive p)))
           (response-information (getf extra :response-information
                                       (broker-response-information broker))))
      (setf (conn-receive-maximum conn) (getf props :receive-maximum 65535)
            (conn-topic-alias-maximum conn) (getf props :topic-alias-maximum 0)
            (conn-maximum-packet-size conn) (getf props :maximum-packet-size)
            (conn-keep-alive conn) keep-alive
            (conn-initial-session-expiry conn) capped-expiry)
      (multiple-value-bind (will will-delay) (will-from-connect p)
        (with-broker-lock (broker)
          (let* ((existing (gethash client-id (broker-sessions broker)))
                 (session nil)
                 (present nil))
            ;; Quotas. A takeover replaces a connection and keeps or replaces
            ;; a session, so it adds to neither count.
            (let ((max (broker-max-sessions broker)))
              (when (and max (null existing)
                         (>= (hash-table-count (broker-sessions broker)) max))
                (log-event :warn "session limit ~d reached; refusing ~a" max client-id)
                (refuse conn #x97)))
            (let ((max (broker-max-connections broker)))
              (when (and max (not (and existing (session-connection existing)))
                         (>= (connected-count broker) max))
                (log-event :warn "connection limit ~d reached; refusing ~a" max client-id)
                (refuse conn #x97)))
            (when (and existing (session-connection existing))
              (let ((old (session-connection existing)))
                (log-event :info "session ~a taken over" client-id)
                (detach-connection broker old)
                (conn-close old #x8E)))
            (cond
              ((and existing (not (connect-clean-start p))
                    (eq (gethash client-id (broker-sessions broker)) existing))
               (setf session existing present t
                     (session-will-at session) nil
                     (session-will session) nil))
              (t
               (when (and existing (eq (gethash client-id (broker-sessions broker)) existing))
                 (end-session broker existing))
               (setf session (make-session client-id)
                     (gethash client-id (broker-sessions broker)) session)))
            (setf (session-expiry-interval session) expiry
                  (session-expires-at session) nil
                  (session-will session) will
                  (session-will-delay session) (or will-delay 0)
                  (session-connection session) conn
                  (conn-session conn) session
                  (conn-state conn) :connected
                  (conn-connected-at conn) (get-universal-time))
            (persist-session broker session)
            (release-pending broker conn)
            (count-stat broker connects)
            (clrhash (conn-inbound-aliases conn))
            (conn-send conn
                       (make-instance
                        'connack-packet
                        :session-present present
                        :properties
                        (append
                         (unless (= (broker-receive-maximum broker) 65535)
                           (list :receive-maximum (broker-receive-maximum broker)))
                         (when (< (broker-maximum-qos broker) 2)
                           (list :maximum-qos (broker-maximum-qos broker)))
                         (unless (broker-retain-available broker)
                           (list :retain-available 0))
                         (when (broker-maximum-packet-size broker)
                           (list :maximum-packet-size (broker-maximum-packet-size broker)))
                         (when assigned
                           (list :assigned-client-identifier client-id))
                         (when (plusp (broker-topic-alias-maximum broker))
                           (list :topic-alias-maximum (broker-topic-alias-maximum broker)))
                         (unless (broker-wildcard-subscription-available broker)
                           (list :wildcard-subscription-available 0))
                         (unless (broker-subscription-identifiers-available broker)
                           (list :subscription-identifier-available 0))
                         (unless (broker-shared-subscription-available broker)
                           (list :shared-subscription-available 0))
                         (when server-ka
                           (list :server-keep-alive server-ka))
                         (when (/= expiry requested-expiry)
                           (list :session-expiry-interval expiry))
                         ;; Only if requested (MQTT-3.1.2-28).
                         (when (and (eql 1 (getf props :request-response-information))
                                    response-information)
                           (list :response-information response-information))
                         (when method
                           (list* :authentication-method method
                                  (when auth-out
                                    (list :authentication-data (payload-octets auth-out)))))
                         (loop for (key value) on extra by #'cddr
                               when (member key '(:reason-string :user-properties))
                                 append (list key value)))))
            (log-event :info "client ~a connected from ~a (session present: ~a)"
                       client-id (transport-peer (conn-transport conn)) present)
            (when present
              ;; Resend unacknowledged messages in order, then continue the queue.
              (let ((inflight (sort (loop for d being the hash-values of (session-inflight session)
                                          collect d)
                                    #'< :key #'delivery-seq)))
                (dolist (d inflight)
                  (if (eq (delivery-state d) :pubrel)
                      (conn-send conn (make-instance 'pubrel-packet :id (delivery-packet-id d)))
                      (unless (send-delivery conn d :dup t)
                        (remhash (delivery-packet-id d) (session-inflight session))
                        (drop-delivery broker d)))))
              (pump-session session)))))
      (call-hook :on-connect (broker-on-connect broker) conn))))

;;; ------------------------------------------------------------------
;;; Packets from a connected client

(defgeneric broker-handle (conn packet))

(defmethod broker-handle ((conn broker-connection) (p packet))
  (protocol-violation "unexpected ~a packet from client" (packet-kind p)))

(defmethod broker-handle ((conn broker-connection) (p connect-packet))
  (protocol-violation "second CONNECT"))

(defmethod broker-handle ((conn broker-connection) (p pingreq-packet))
  (conn-send conn (make-instance 'pingresp-packet)))

(defmethod broker-handle ((conn broker-connection) (p publish-packet))
  (let* ((broker (conn-broker conn))
         (props (packet-properties p))
         (alias (getf props :topic-alias))
         (topic (packet-topic p))
         (qos (packet-qos p))
         (id (packet-id p)))
    (when (> qos (broker-maximum-qos broker))
      (violation #x9B "QoS ~d exceeds the maximum ~d" qos (broker-maximum-qos broker)))
    (when (and (packet-retain p) (not (broker-retain-available broker)))
      (violation #x9A "retain is not supported"))
    (when (getf props :subscription-identifiers)
      (protocol-violation "PUBLISH from a client may not carry subscription identifiers"))
    (when alias
      (when (> alias (broker-topic-alias-maximum broker))
        (violation #x94 "topic alias ~d exceeds the maximum ~d"
                   alias (broker-topic-alias-maximum broker)))
      (if (plusp (length topic))
          (setf (gethash alias (conn-inbound-aliases conn)) topic)
          (setf topic (or (gethash alias (conn-inbound-aliases conn))
                          (protocol-violation "unknown topic alias ~d" alias)))))
    (unless (valid-topic-name-p topic)
      (violation #x90 "invalid topic name ~s" topic))
    (count-stat broker messages-received)
    (check-publish-rate conn)
    (let* ((authz (broker-authorize-publish broker))
           (too-deep (too-many-levels-p broker topic))
           (decision (cond ((or too-deep (null authz)) t)
                           (t (call-policy-hook :authorize-publish authz (conn-client-id conn)
                                                (conn-username conn) topic qos
                                                (packet-retain p)))))
           (store (broker-store broker))
           (hook-failed (or (eq decision :error)
                            ;; Without a working store a QoS 1/2 message
                            ;; cannot be acknowledged as kept.
                            (and store (plusp qos) (store-failed store))))
           (allowed (and (not too-deep) (not hook-failed) decision))
           (over-quota too-deep)
           (session (conn-session conn))
           (published nil))
      (with-broker-lock (broker)
        (when (and (= qos 2) (gethash id (session-inbound-qos2 session)))
          ;; Duplicate: acknowledge again without routing.
          (conn-send conn (make-instance 'pubrec-packet :id id))
          (return-from broker-handle))
        (when (and (= qos 2)
                   (>= (hash-table-count (session-inbound-qos2 session))
                       (broker-receive-maximum broker)))
          (violation #x93 "receive maximum exceeded"))
        (when (and allowed (packet-retain p)
                   (retained-quota-exceeded-p broker topic (packet-payload p)))
          (setf allowed nil over-quota t))
        (when over-quota
          (count-stat broker quota-refusals)
          (log-event :warn "client ~a: PUBLISH to ~s exceeds a quota; refused"
                     (conn-client-id conn) topic))
        (let ((count 0))
          (when allowed
            (let* ((interval (getf props :message-expiry-interval))
                   (msg (make-message :topic topic :payload (packet-payload p) :qos qos
                                      :retain (packet-retain p)
                                      :properties (plist-remove props :topic-alias)))
                   (stored (make-stored-message msg
                                                :expires-at (and interval (+ (now) interval))
                                                :origin (conn-client-id conn))))
              (setf count (publish-stored broker stored)
                    published msg)))
          (let ((rc (cond (over-quota #x97)
                          (hook-failed #x80)
                          ((not allowed) #x87)
                          ((zerop count) #x10)
                          (t 0))))
            (case qos
              (1 (conn-send conn (make-instance 'puback-packet :id id :reason-code rc)))
              (2 (unless (reason-code-error-p rc)
                   (setf (gethash id (session-inbound-qos2 session)) t)
                   (persist-inbound-qos2 broker session id))
                 (conn-send conn (make-instance 'pubrec-packet :id id :reason-code rc)))))))
      (when published
        (call-hook :on-publish (broker-on-publish broker) conn published)))))

(defmethod broker-handle ((conn broker-connection) (p pubrel-packet))
  (with-broker-lock ((conn-broker conn))
    (let ((session (conn-session conn)) (id (packet-id p)))
      (if (remhash id (session-inbound-qos2 session))
          (progn (persist-inbound-qos2-delete (conn-broker conn) session id)
                 (conn-send conn (make-instance 'pubcomp-packet :id id)))
          (conn-send conn (make-instance 'pubcomp-packet :id id :reason-code #x92))))))

(defmethod broker-handle ((conn broker-connection) (p puback-packet))
  (with-broker-lock ((conn-broker conn))
    (let* ((session (conn-session conn))
           (d (gethash (packet-id p) (session-inflight session))))
      (when (and d (= (delivery-qos d) 1))
        (remhash (packet-id p) (session-inflight session))
        (drop-delivery (conn-broker conn) d)
        (pump-session session)))))

(defmethod broker-handle ((conn broker-connection) (p pubrec-packet))
  (with-broker-lock ((conn-broker conn))
    (let* ((session (conn-session conn))
           (id (packet-id p))
           (d (gethash id (session-inflight session))))
      (cond
        ((and d (= (delivery-qos d) 2))
         (if (reason-code-error-p (packet-reason-code p))
             (progn (remhash id (session-inflight session))
                    (drop-delivery (conn-broker conn) d)
                    (pump-session session))
             (progn (setf (delivery-state d) :pubrel)
                    (persist-delivery-pubrel (conn-broker conn) d)
                    (conn-send conn (make-instance 'pubrel-packet :id id)))))
        (t (conn-send conn (make-instance 'pubrel-packet :id id :reason-code #x92)))))))

(defmethod broker-handle ((conn broker-connection) (p pubcomp-packet))
  (with-broker-lock ((conn-broker conn))
    (let* ((session (conn-session conn))
           (d (gethash (packet-id p) (session-inflight session))))
      (when (and d (eq (delivery-state d) :pubrel))
        (remhash (packet-id p) (session-inflight session))
        (drop-delivery (conn-broker conn) d)
        (pump-session session)))))

(defun filter-has-wildcard-p (filter)
  (or (find #\+ filter) (find #\# filter)))

(defmethod broker-handle ((conn broker-connection) (p subscribe-packet))
  (let* ((broker (conn-broker conn))
         (sub-id (first (getf (packet-properties p) :subscription-identifiers)))
         (authz (broker-authorize-subscribe broker))
         (codes '())
         (retained-sends '()))
    (when (and sub-id (not (broker-subscription-identifiers-available broker)))
      (violation #xA1 "subscription identifiers are not supported"))
    ;; Authorization runs outside the lock; it may be slow.
    (let ((decisions
            (mapcar (lambda (s)
                      (if authz
                          (call-policy-hook :authorize-subscribe authz
                                            (conn-client-id conn) (conn-username conn)
                                            (subscription-filter s) (subscription-qos s))
                          t))
                    (packet-subscriptions p))))
      (with-broker-lock (broker)
        (let ((session (conn-session conn)))
          (loop for s in (packet-subscriptions p)
                for decision in decisions
                do (let ((filter (subscription-filter s)))
                     (multiple-value-bind (share-name real-filter) (parse-shared-subscription filter)
                       (when (and share-name (not (eq share-name :invalid))
                                  (subscription-no-local s))
                         (protocol-violation "No Local on a shared subscription"))
                       (let ((code
                               (cond
                                 ((eq share-name :invalid) #x8F)
                                 ((and (null share-name) (not (valid-topic-filter-p filter))) #x8F)
                                 ((too-many-levels-p broker (or real-filter filter)) #x97)
                                 ((let ((max (broker-max-subscriptions broker)))
                                    (and max
                                         (not (nth-value 1 (gethash filter (session-subscriptions
                                                                            session))))
                                         (>= (hash-table-count (session-subscriptions session))
                                             max)))
                                  #x97)
                                 ((and share-name (not (broker-shared-subscription-available broker)))
                                  #x9E)
                                 ((and (not (broker-wildcard-subscription-available broker))
                                       (filter-has-wildcard-p (or real-filter filter)))
                                  #xA2)
                                 ((eq decision :error) #x80)
                                 ((null decision) #x87)
                                 (t (min (subscription-qos s) (broker-maximum-qos broker)
                                         (if (integerp decision) decision 2))))))
                         (push code codes)
                         (unless (reason-code-error-p code)
                           (let* ((real (or real-filter filter))
                                  (granted (make-subscription
                                            real :qos code
                                                 :no-local (subscription-no-local s)
                                                 :retain-as-published
                                                 (subscription-retain-as-published s)
                                                 :retain-handling (subscription-retain-handling s)))
                                  (entry (make-sub-entry granted real share-name sub-id))
                                  (existed (gethash filter (session-subscriptions session))))
                             (setf (gethash filter (session-subscriptions session)) entry)
                             (persist-subscription broker session filter entry)
                             (trie-insert (broker-trie broker) real (session-client-id session)
                                          entry :share-name share-name)
                             (when (and (null share-name)
                                        (case (subscription-retain-handling s)
                                          (0 t)
                                          (1 (not existed))
                                          (t nil)))
                               (push (cons real entry) retained-sends))))))))
          (count-stat broker quota-refusals (count #x97 codes))
          (conn-send conn (make-instance 'suback-packet :id (packet-id p)
                                                        :reason-codes (nreverse codes)))
          ;; Retained messages for new subscriptions, after the SUBACK.
          (dolist (rs (nreverse retained-sends))
            (destructuring-bind (real . entry) rs
              (let ((expired '()))
                (maphash (lambda (topic stored)
                           (cond ((expired-p stored) (push topic expired))
                                 ((topic-matches-p real topic)
                                  (session-enqueue broker session stored
                                                   (min (message-qos (stored-message-message stored))
                                                        (subscription-qos
                                                         (sub-entry-subscription entry)))
                                                   t
                                                   (when (sub-entry-identifier entry)
                                                     (list (sub-entry-identifier entry)))))))
                         (broker-retained broker))
                (dolist (topic expired) (set-retained broker topic nil))))))))))

(defmethod broker-handle ((conn broker-connection) (p unsubscribe-packet))
  (let ((broker (conn-broker conn)))
    (with-broker-lock (broker)
      (let* ((session (conn-session conn))
             (codes (mapcar (lambda (filter)
                              (let ((entry (gethash filter (session-subscriptions session))))
                                (if entry
                                    (progn
                                      (remhash filter (session-subscriptions session))
                                      (persist-unsubscription broker session filter)
                                      (trie-remove (broker-trie broker) (sub-entry-filter entry)
                                                   (session-client-id session)
                                                   :share-name (sub-entry-share-name entry))
                                      0)
                                    #x11)))
                            (packet-filters p))))
        (conn-send conn (make-instance 'unsuback-packet :id (packet-id p)
                                                        :reason-codes codes))))))

(defmethod broker-handle ((conn broker-connection) (p disconnect-packet))
  (let ((sei (getf (packet-properties p) :session-expiry-interval)))
    (when sei
      (when (and (zerop (conn-initial-session-expiry conn)) (plusp sei))
        (protocol-violation "session expiry interval changed from zero"))
      (with-broker-lock ((conn-broker conn))
        (setf (session-expiry-interval (conn-session conn)) sei))))
  ;; Only Normal disconnection (0x00) discards the will (3.1.2.5).
  (setf (conn-publish-will conn) (/= (packet-reason-code p) #x00))
  (error 'end-connection))

(defmethod broker-handle ((conn broker-connection) (p auth-packet))
  (let ((method (getf (packet-properties p) :authentication-method))
        (fn (broker-enhanced-authenticate (conn-broker conn))))
    (unless (and fn (conn-auth-method conn) (equal method (conn-auth-method conn))
                 (member (packet-reason-code p) '(#x18 #x19)))
      (protocol-violation "unexpected AUTH"))
    (when (= (packet-reason-code p) #x19)
      (setf (conn-auth-state conn) nil))
    (multiple-value-bind (status out new-state)
        (call-policy-hook :enhanced-authenticate fn (conn-client-id conn) method
                          (getf (packet-properties p) :authentication-data)
                          (conn-auth-state conn))
      (setf (conn-auth-state conn) new-state)
      (flet ((auth (rc)
               (conn-send conn (make-instance 'auth-packet
                                              :reason-code rc
                                              :properties (list* :authentication-method method
                                                                 (when out
                                                                   (list :authentication-data
                                                                         (payload-octets out))))))))
        (case status
          (:success (auth #x00))
          (:continue (auth #x18))
          (:error (violation #x80 "re-authentication hook failed"))
          (t (violation (if (integerp status) status #x87) "re-authentication failed")))))))

;;; ------------------------------------------------------------------
;;; Connection threads

(defun serve-connection (broker sock tls spec)
  "Run a connection accepted while counted as pending (RESERVE-PENDING). SPEC
is the listener's plist."
  (let ((cell (list nil)))
    (unwind-protect (%serve-connection broker sock tls spec cell)
      ;; Uncount it if it ended before its CONNECT was accepted.
      (with-broker-lock (broker)
        (if (car cell)
            (release-pending broker (car cell))
            (decf (broker-pending-count broker)))))))

(defun %serve-connection (broker sock tls spec cell)
  (let* ((deadline (+ (now) (broker-connect-timeout broker)))
         (transport
           (handler-case
               (if tls
                   (make-tls-socket-transport sock tls :server t
                                                       :timeout (broker-connect-timeout broker))
                   (make-tcp-socket-transport sock))
             (error (e)
               (log-event :info "TLS handshake failed: ~a" e)
               (ignore-errors (usocket:socket-close sock))
               (return-from %serve-connection)))))
    (destructuring-bind (&key websocket allowed-origins trust-proxy &allow-other-keys) spec
      (let ((target nil) (headers nil))
        (when websocket
          ;; The opening handshake counts against the connect timeout too.
          (handler-case
              (with-timeout-watchdog ((max 0.1 (- deadline (now)))
                                      (lambda () (transport-shutdown transport)))
                (multiple-value-setq (target headers)
                  (websocket-upgrade transport :server t :path websocket
                                               :allowed-origins allowed-origins)))
            (error (e)
              (log-event :info "WebSocket handshake failed: ~a" e)
              (transport-close transport)
              (return-from %serve-connection))))
        (%serve-transport broker transport deadline cell
                          :websocket-target target :websocket-headers headers
                          :forwarded-for (and trust-proxy (forwarded-for headers)))))))

(defun forwarded-for (headers)
  "The client address a reverse proxy reports: the last X-Forwarded-For entry,
the one the proxy itself added. Entries before it came from the client and
cannot be trusted."
  (let ((value (cdr (assoc "x-forwarded-for" headers :test #'string=))))
    (when value
      (let ((last (string-trim '(#\Space #\Tab)
                               (subseq value (1+ (or (position #\, value :from-end t) -1))))))
        (and (plusp (length last)) last)))))

(defun %serve-transport (broker transport deadline cell
                         &key websocket-target websocket-headers forwarded-for)
  (let* ((sock (transport-socket transport))
         (conn (make-instance 'broker-connection :broker broker :transport transport
                                                 :connect-deadline deadline)))
    (setf (conn-websocket-target conn) websocket-target
          (conn-websocket-headers conn) websocket-headers)
    (setf (car cell) conn)
    (watch-writes transport (broker-write-timeout broker))
    (setf (conn-reader-thread conn) (bt:current-thread)
          (conn-peer-address conn) (ignore-errors
                                    (let ((addr (usocket:get-peer-address sock)))
                                      (if (vectorp addr)
                                          (usocket:host-to-hostname addr)
                                          (princ-to-string addr))))
          (conn-peer-port conn) (ignore-errors (usocket:get-peer-port sock))
          (conn-peer-certificate conn) (transport-peer-certificate transport))
    (when forwarded-for
      ;; The socket's peer is the proxy; its port says nothing about the client.
      (setf (conn-peer-address conn) forwarded-for
            (conn-peer-port conn) nil))
    (with-broker-lock (broker)
      (unless (broker-running broker)
        (transport-close transport)
        (return-from %serve-transport))
      (setf (gethash conn (broker-connections broker)) t))
    (setf (conn-writer-thread conn)
          (spawn "mqtt5 broker writer" (lambda () (writer-loop conn))))
    (unwind-protect (let ((*connection* conn))
                      (connection-reader conn))
      (with-broker-lock (broker)
        (detach-connection broker conn))
      (when (conn-connected-at conn)
        (let ((*connection* conn))
          (call-hook :on-disconnect (broker-on-disconnect broker) conn)))
      (setf (conn-state conn) :closing)
      (conn-send conn :close)
      (join-quietly (conn-writer-thread conn) 10)
      (transport-close transport)
      (log-event :debug "connection ~a closed" (conn-client-id conn)))))

(defun connection-reader (conn)
  (let* ((broker (conn-broker conn))
         (transport (conn-transport conn))
         (max (broker-maximum-packet-size broker)))
    (handler-case
        (flet ((next ()
                 (multiple-value-bind (p size)
                     (transport-read-packet transport :maximum-packet-size max)
                   (when p
                     (count-stat broker packets-received)
                     (count-stat broker bytes-received size)
                     (setf (conn-last-activity conn) (now)))
                   p)))
          (let ((first (next)))
            (unless (typep first 'connect-packet)
              (return-from connection-reader))
            (accept-connect conn first)
            (loop for p = (next)
                  while p
                  do (broker-handle conn p))))
      (end-connection () nil)
      (unsupported-protocol-version (e)
        (if (member (unsupported-protocol-level e) '(3 4))
            ;; A 3.x client understands only the 3.x CONNACK: refused,
            ;; unacceptable protocol version.
            (conn-send conn (make-octets-from-list '(#x20 #x02 #x00 #x01)))
            (conn-send conn (make-instance 'connack-packet :reason-code #x84))))
      (mqtt-protocol-violation (e)
        (log-event :info "client ~a: ~a" (conn-client-id conn) e)
        (unless (= (error-reason-code e) #x96) (count-stat broker protocol-errors))
        (if (eq (conn-state conn) :connecting)
            (conn-send conn (make-instance 'connack-packet :reason-code (error-reason-code e)))
            (conn-send conn (make-instance 'disconnect-packet
                                           :reason-code (error-reason-code e)))))
      (error (e)
        (log-event :debug "connection ~a: ~a" (conn-client-id conn) e)))))

(defun make-octets-from-list (list)
  (coerce list 'octets))

(defun reserve-pending (broker)
  "Count a newly accepted connection as pending, unless MAX-PENDING-CONNECTIONS
are already; then return NIL, logging at most once a second."
  (with-broker-lock (broker)
    (let ((max (broker-max-pending-connections broker)))
      (if (and max (>= (broker-pending-count broker) max))
          (let ((now (now)))
            (when (> (- now (broker-pending-warned-at broker)) 1)
              (setf (broker-pending-warned-at broker) now)
              (log-event :warn "~d connections pending CONNECT; refusing new ones" max))
            nil)
          (progn (incf (broker-pending-count broker)) t)))))

(defstruct (listener (:constructor %make-listener
                         (socket spec host %tls
                          &aux (port (listener-socket-port socket))))
                     (:copier nil))
  "A broker listener: its socket, the plist it was made from, and its current
TLS-OPTIONS (NIL for plain TCP)."
  (socket nil :read-only t)
  (spec nil :read-only t)
  (host nil :read-only t)
  (port nil :read-only t)               ; the local port, kept after closing
  ;; Replaced by RELOAD-LISTENER-TLS; read with LISTENER-TLS.
  (%tls nil)
  (lock (bt:make-lock "mqtt5 listener") :read-only t)
  (open t)
  (thread nil))

(defmethod print-object ((l listener) stream)
  (print-unreadable-object (l stream :type t :identity t)
    (format stream "~a:~a~:[~; TLS~]~:[~; WebSocket~]~:[ closed~;~]"
            (listener-host l) (listener-port l) (listener-%tls l)
            (getf (listener-spec l) :websocket) (listener-open l))))

(defun listener-tls (listener)
  "The TLS-OPTIONS new connections to LISTENER are handshaken with, or NIL for a
plain TCP listener."
  (bt:with-lock-held ((listener-lock listener))
    (listener-%tls listener)))

(defun accept-loop (broker listener)
  (loop with socket = (listener-socket listener)
        while (and (broker-running broker) (listener-open listener))
        do (handler-case
               (when (usocket:wait-for-input socket :timeout 0.25 :ready-only t)
                 (let ((sock (usocket:socket-accept socket :element-type 'octet))
                       ;; Read per connection: RELOAD-LISTENER-TLS may have
                       ;; replaced it.
                       (tls (listener-tls listener))
                       (spec (listener-spec listener)))
                   (when sock
                     (count-stat broker connections-accepted)
                     (if (reserve-pending broker)
                         (progn
                           (ignore-errors (setf (usocket:socket-option sock :tcp-nodelay) t))
                           (handler-bind ((error (lambda (e)
                                                   (declare (ignore e))
                                                   (with-broker-lock (broker)
                                                     (decf (broker-pending-count broker)))
                                                   (ignore-errors (usocket:socket-close sock)))))
                             (spawn "mqtt5 broker connection"
                                    (lambda () (serve-connection broker sock tls spec)))))
                         (progn (count-stat broker connections-rejected)
                                (ignore-errors (usocket:socket-close sock)))))))
             (error (e)
               (when (and (broker-running broker) (listener-open listener))
                 (log-event :warn "accept failed: ~a" e)
                 (sleep 0.1))))))

(defun open-broker-listener (broker spec)
  "Open a listener from SPEC, a listener plist, start accepting on it and add
it to the broker's listeners. Its TLS files are loaded and checked before the
socket is opened. Signals an error, leaving nothing open, if the broker is not
running or the listener cannot be opened."
  (destructuring-bind (&key (host "0.0.0.0") (port 1883) tls websocket allowed-origins
                         trust-proxy)
      spec
    (declare (ignore allowed-origins trust-proxy))  ; read by SERVE-CONNECTION
    (let* ((tls (and tls (prepare-server-tls tls)))
           (listener (%make-listener (open-listener host port) spec host tls))
           (added nil))
      (unwind-protect
           (progn
             (setf (listener-thread listener)
                   (spawn (format nil "mqtt5 broker accept ~d" (listener-port listener))
                          (lambda () (accept-loop broker listener))))
             (with-broker-lock (broker)
               (unless (broker-running broker)
                 (error 'mqtt-error :message "broker is not running"))
               (setf (broker-listener-list broker)
                     (append (broker-listener-list broker) (list listener))
                     added t))
             (log-event :info "listening on ~a:~d~:[~; (TLS)~]~:[~; (WebSocket)~]"
                        host (listener-port listener) tls websocket)
             listener)
        (unless added
          (close-broker-listener listener))))))

(defun close-broker-listener (listener)
  "Stop LISTENER's accept thread and close its socket. Connections it accepted
are not affected. Must not be called with the broker lock held: the accept
thread takes it."
  (setf (listener-open listener) nil)
  (join-quietly (listener-thread listener))
  (ignore-errors (usocket:socket-close (listener-socket listener))))

(defun housekeeping-loop (broker)
  (with-broker-lock (broker)
    (loop while (broker-running broker)
          do (let ((now (now)))
               (loop for conn being the hash-keys of (broker-connections broker)
                     do (case (conn-state conn)
                          (:connecting
                           (when (> now (conn-connect-deadline conn))
                             (transport-shutdown (conn-transport conn))))
                          (:closing
                           (let ((deadline (conn-close-deadline conn)))
                             (when (and deadline (> now deadline))
                               (transport-shutdown (conn-transport conn)))))
                          (:connected
                           (let ((ka (conn-keep-alive conn)))
                             (when (and (plusp ka)
                                        (> (- now (conn-last-activity conn)) (* 1.5 ka)))
                               (log-event :info "client ~a keep alive timeout"
                                          (conn-client-id conn))
                               (count-stat broker keep-alive-timeouts)
                               (conn-close conn #x8D))))))
               ;; Checked again: STOP-BROKER may have run while this waited.
               (when (broker-running broker)
                 (dolist (session (loop for s being the hash-values of (broker-sessions broker)
                                        collect s))
                   (when (and (session-will-at session) (>= now (session-will-at session)))
                     (publish-will broker session))
                   (when (and (null (session-connection session))
                              (session-expires-at session)
                              (>= now (session-expires-at session)))
                     (end-session broker session)))
                 (compact-store broker))
               (let ((interval (broker-sys-interval broker)))
                 (when (and interval (>= (- now (broker-sys-published-at broker)) interval))
                   (setf (broker-sys-published-at broker) now)
                   (publish-sys broker))))
             (bt:condition-wait (broker-cv broker) (broker-lock broker) :timeout 0.25))))

(defun publish-sys (broker)
  "Publish BROKER-STATS as retained messages on $SYS/broker/<name>. Broker
lock held."
  (loop for (key value) on (broker-stats broker) by #'cddr
        do (publish-stored
            broker
            (make-stored-message
             (make-message :topic (format nil "$SYS/broker/~(~a~)" key)
                           :payload (princ-to-string value) :retain t)))))

;;; ------------------------------------------------------------------
;;; Public interface

(defun open-store (broker)
  "Load the broker's state from its store, write it back as a snapshot, and
start the store. Broker lock held."
  (let ((store (broker-store broker)))
    ;; Start from the store alone, not from a previous run of this broker.
    (clrhash (broker-sessions broker))
    (clrhash (broker-retained broker))
    (setf (slot-value broker 'trie) (make-tnode))
    (let ((records (store-open store)))
      (handler-bind ((error (lambda (e)
                              (declare (ignore e))
                              (ignore-errors (store-close store)))))
        (load-broker-state broker records)
        (store-replace store (snapshot-records broker))
        (store-start store (lambda (condition)
                             (call-hook :on-store-error (broker-on-store-error broker)
                                        condition)))))))

(defun start-broker (broker)
  "Open the broker's listeners and start serving. Returns the broker. A
broker with a store first loads its state from it."
  (with-broker-lock (broker)
    (when (broker-running broker)
      (error 'mqtt-error :message "broker is already running"))
    (when (broker-store broker)
      (open-store broker))
    (setf (broker-running broker) t
          (broker-stop-publishes-wills broker) t
          (broker-started-at broker) (now)))
  (handler-bind ((error (lambda (e)
                          (declare (ignore e))
                          (ignore-errors (stop-broker broker)))))
    (dolist (spec (broker-listener-specs broker))
      (open-broker-listener broker spec))
    (push (spawn "mqtt5 broker housekeeping" (lambda () (housekeeping-loop broker)))
          (broker-threads broker))
    (push (spawn "mqtt5 broker local delivery" (lambda () (local-delivery-loop broker)))
          (broker-threads broker))
    (start-bridges broker))
  broker)

(defun local-delivery-loop (broker)
  "Call BROKER-SUBSCRIBE functions, in order, outside the broker lock."
  (loop
    (let ((item (mailbox-get (broker-local-mailbox broker))))
      (when (eq item :stop) (return))
      (destructuring-bind (ls . message) item
        ;; Skip deliveries queued before an unsubscribe.
        (when (member ls (with-broker-lock (broker) (broker-local-subscriptions broker)))
          (handler-case (funcall (local-subscription-function ls) message)
            (error (e) (log-event :error "broker-subscribe function for ~s: ~a"
                                  (local-subscription-filter ls) e))))))))

(defun stop-broker (broker &key (timeout 5) (publish-wills (null (broker-store broker))))
  "Disconnect every client with 0x8B (Server shutting down) and close the
listeners. With PUBLISH-WILLS true the wills of the clients connected are
published now; the default for a broker with a store is to keep them, as a
crash would, so they are published after a restart unless the clients
reconnect within their will delay."
  ;; Bridges first, outside the broker lock: their threads take it.
  (stop-bridges broker)
  (let ((conns '()))
    (with-broker-lock (broker)
      (setf (broker-running broker) nil
            (broker-stop-publishes-wills broker) publish-wills)
      (setf conns (loop for c being the hash-keys of (broker-connections broker) collect c))
      (dolist (c conns)
        (if (eq (conn-state c) :connected)
            (conn-close c #x8B)
            (transport-shutdown (conn-transport c))))
      (mailbox-put (broker-local-mailbox broker) :stop)
      (cv-broadcast (broker-cv broker)))
    (mapc #'join-quietly (broker-threads broker))
    (setf (broker-threads broker) nil)
    (mapc #'close-broker-listener
          (with-broker-lock (broker)
            (shiftf (broker-listener-list broker) nil)))
    ;; Give connections a moment to flush their DISCONNECT, then force.
    (let ((deadline (+ (now) timeout)))
      (loop while (and (< (now) deadline)
                       (some (lambda (c) (bt:thread-alive-p (conn-reader-thread c))) conns))
            do (sleep 0.02))
      (dolist (c conns)
        (transport-shutdown (conn-transport c)))
      (dolist (c conns)
        (join-quietly (conn-reader-thread c) 2)))
    (let ((store (broker-store broker)))
      (when store
        (store-close store)))
    broker))

(defmacro with-broker ((var &rest args) &body body)
  "Create and start a broker, run BODY, and stop it."
  (multiple-value-bind (decls forms) (split-declarations body)
    `(let ((,var (make-broker ,@args)))
       ,@decls
       (start-broker ,var)
       (unwind-protect (progn ,@forms)
         (stop-broker ,var)))))

(defun broker-listener-port (broker &optional (index 0))
  "The local port of the INDEXth listener (useful with port 0)."
  (listener-port (nth index (broker-listeners broker))))

;;; Listeners at run time

(defun broker-listeners (broker)
  "The broker's open listeners, in the order they were opened: those of
MAKE-BROKER's :LISTENERS, then those ADD-BROKER-LISTENER added."
  (with-broker-lock (broker)
    (copy-list (broker-listener-list broker))))

(defun find-broker-listener (broker listener)
  "The open listener LISTENER designates: a LISTENER, or a local port number.
Signals an error if there is none."
  (or (with-broker-lock (broker)
        (find-if (lambda (l)
                   (if (integerp listener)
                       (eql listener (listener-port l))
                       (eq listener l)))
                 (broker-listener-list broker)))
      (error 'mqtt-error :message (format nil "no open listener ~a" listener))))

(defun add-broker-listener (broker &rest spec &key host port tls websocket allowed-origins
                                                   trust-proxy)
  "Open another listener on a running broker and return it. The arguments are
those of a listener plist in MAKE-BROKER's :LISTENERS. A TLS listener's
certificate, key and CA files are loaded and checked first; if they are
unusable, or the port cannot be bound, this signals an error and opens
nothing. Listeners added at run time are not reopened by a later START-BROKER."
  (declare (ignore host port tls websocket allowed-origins trust-proxy))
  (unless (broker-running broker)
    (error 'mqtt-error :message "broker is not running"))
  (open-broker-listener broker spec))

(defun remove-broker-listener (broker listener)
  "Stop accepting connections on LISTENER (a LISTENER or its local port) and
close its socket. Connections it already accepted continue: close them with
BROKER-DISCONNECT-CLIENT if they should end too. Returns the listener."
  (let ((l (find-broker-listener broker listener)))
    (with-broker-lock (broker)
      (setf (broker-listener-list broker) (remove l (broker-listener-list broker))))
    (close-broker-listener l)
    (log-event :info "stopped listening on ~a:~d" (listener-host l) (listener-port l))
    l))

(defun reload-listener-tls (broker listener &optional tls)
  "Replace the TLS settings of LISTENER (a LISTENER or its local port) for
connections accepted from now on; connections already established, and
handshakes already under way, keep the settings they started with. TLS is T, a
TLS-OPTIONS or a plist of MAKE-TLS-OPTIONS arguments; NIL reads the current
settings' files again, as after a certificate was renewed in place. The new
certificate, key and CA files are loaded and checked before the swap: if they
are unusable this signals an error and the old settings stay in force.
Returns the new TLS-OPTIONS."
  (let* ((l (find-broker-listener broker listener))
         (old (listener-tls l)))
    (unless old
      (error 'mqtt-error :message (format nil "~a is not a TLS listener" l)))
    (let ((new (prepare-server-tls (or tls old))))
      (bt:with-lock-held ((listener-lock l))
        (setf (listener-%tls l) new))
      (log-event :info "reloaded TLS settings of ~a:~d" (listener-host l) (listener-port l))
      new)))

(defun broker-retained-count (broker)
  (with-broker-lock (broker) (hash-table-count (broker-retained broker))))

(defun broker-session-count (broker)
  (with-broker-lock (broker) (hash-table-count (broker-sessions broker))))

(defun broker-publish (broker topic payload &key (qos 0) retain properties)
  "Publish a message from the broker itself. Returns the number of
subscriptions it was delivered to."
  (check-qos qos)
  (unless (valid-topic-name-p topic)
    (error 'mqtt-error :message (format nil "invalid topic name ~s" topic)))
  (let* ((interval (getf properties :message-expiry-interval))
         (stored (make-stored-message (make-message :topic topic :payload payload :qos qos
                                                    :retain retain :properties properties)
                                      :expires-at (and interval (+ (now) interval)))))
    (with-broker-lock (broker)
      (publish-stored broker stored))))

;;; ------------------------------------------------------------------
;;; In-process subscribers

(defun broker-subscribe (broker filter function &key (retained t))
  "Call FUNCTION with each MESSAGE published to a topic matching FILTER, from
clients and from BROKER-PUBLISH. With RETAINED true, the retained messages
FILTER matches are delivered first. FUNCTION runs on the broker's local
delivery thread, one message at a time, outside the broker lock. Returns a
subscription to pass to BROKER-UNSUBSCRIBE."
  (when (parse-shared-subscription filter)
    (error 'mqtt-error :message (format nil "shared subscriptions are for clients: ~s" filter)))
  (unless (valid-topic-filter-p filter)
    (error 'mqtt-error :message (format nil "invalid topic filter ~s" filter)))
  (let ((ls (make-local-subscription filter function)))
    (with-broker-lock (broker)
      (setf (broker-local-subscriptions broker)
            (append (broker-local-subscriptions broker) (list ls)))
      (when retained
        (dolist (stored (live-retained broker filter))
          (mailbox-put (broker-local-mailbox broker)
                       (cons ls (stored-message-message stored))))))
    ls))

(defun broker-unsubscribe (broker subscription)
  "Stop a BROKER-SUBSCRIBE subscription. Returns true if it was active."
  (with-broker-lock (broker)
    (when (member subscription (broker-local-subscriptions broker))
      (setf (broker-local-subscriptions broker)
            (remove subscription (broker-local-subscriptions broker)))
      t)))

;;; ------------------------------------------------------------------
;;; Administration

(defun live-retained (broker filter)
  "Retained messages on topics FILTER matches, dropping expired ones, sorted
by topic. Broker lock held."
  (let ((live '()) (expired '()))
    (maphash (lambda (topic stored)
               (cond ((expired-p stored) (push topic expired))
                     ((topic-matches-p filter topic) (push stored live))))
             (broker-retained broker))
    (dolist (topic expired) (set-retained broker topic nil))
    (sort live #'string< :key (lambda (s) (message-topic (stored-message-message s))))))

(defun broker-stats (broker)
  "A plist of the broker's current state and its counts since it started:
:UPTIME (seconds), :CLIENTS, :PENDING-CONNECTIONS, :SESSIONS, :SUBSCRIPTIONS,
:RETAINED-MESSAGES, :QUEUED-MESSAGES (QoS 1/2 waiting to be sent),
:INFLIGHT-MESSAGES (sent, awaiting acknowledgement), then the counters
:CONNECTIONS-ACCEPTED, :CONNECTIONS-REJECTED (over MAX-PENDING-CONNECTIONS),
:CONNECTS, :CONNECTS-REFUSED, :PACKETS-RECEIVED, :PACKETS-SENT,
:BYTES-RECEIVED, :BYTES-SENT, :MESSAGES-RECEIVED, :MESSAGES-SENT,
:MESSAGES-DROPPED, :QUOTA-REFUSALS, :PROTOCOL-ERRORS, :KEEP-ALIVE-TIMEOUTS."
  (let ((c (broker-counters broker)))
    (with-broker-lock (broker)
      (let ((subscriptions 0) (queued 0) (inflight 0))
        (loop for s being the hash-values of (broker-sessions broker)
              do (incf subscriptions (hash-table-count (session-subscriptions s)))
                 (incf queued (fifo-count (session-pending s)))
                 (incf inflight (hash-table-count (session-inflight s))))
        (list :uptime (if (broker-started-at broker)
                          (floor (- (now) (broker-started-at broker)))
                          0)
              :clients (connected-count broker)
              :pending-connections (broker-pending-count broker)
              :sessions (hash-table-count (broker-sessions broker))
              :subscriptions subscriptions
              :retained-messages (hash-table-count (broker-retained broker))
              :queued-messages queued
              :inflight-messages inflight
              :connections-accepted (counters-connections-accepted c)
              :connections-rejected (counters-connections-rejected c)
              :connects (counters-connects c)
              :connects-refused (counters-connects-refused c)
              :packets-received (counters-packets-received c)
              :packets-sent (counters-packets-sent c)
              :bytes-received (counters-bytes-received c)
              :bytes-sent (counters-bytes-sent c)
              :messages-received (counters-messages-received c)
              :messages-sent (counters-messages-sent c)
              :messages-dropped (counters-messages-dropped c)
              :quota-refusals (counters-quota-refusals c)
              :protocol-errors (counters-protocol-errors c)
              :keep-alive-timeouts (counters-keep-alive-timeouts c))))))

(defun broker-clients (broker)
  "The connections of the clients currently connected, oldest first. Read
them with the CONNECTION- functions."
  (with-broker-lock (broker)
    (sort (loop for c being the hash-keys of (broker-connections broker)
                when (eq (conn-state c) :connected) collect c)
          #'< :key #'conn-connected-at)))

(defun broker-session-ids (broker)
  "The client identifiers of all sessions, connected or not, sorted."
  (with-broker-lock (broker)
    (sort (loop for id being the hash-keys of (broker-sessions broker) collect id)
          #'string<)))

(defun disconnect-properties (reason-code server-reference reason-string)
  "The properties of a DISCONNECT the broker sends with REASON-CODE, checked."
  (unless (valid-reason-code-p reason-code :disconnect)
    (error 'mqtt-error
           :message (format nil "0x~2,'0x is not a DISCONNECT reason code" reason-code)))
  (when (and server-reference (not (redirect-code-p reason-code)))
    ;; The Server Reference goes with 0x9C or 0x9D (4.11).
    (error 'mqtt-error
           :message (format nil "a server reference needs reason code 0x9C or 0x9D, not 0x~2,'0x"
                            reason-code)))
  (check-type server-reference (or null string))
  (check-type reason-string (or null string))
  (append (when server-reference (list :server-reference server-reference))
          (when reason-string (list :reason-string reason-string))))

(defun disconnect-connection (conn reason-code properties)
  "Send a DISCONNECT with REASON-CODE and PROPERTIES, then close."
  (conn-send conn (make-instance 'disconnect-packet :reason-code reason-code
                                                    :properties properties))
  (conn-close conn))

(defun broker-disconnect-client (broker client-id &key server-reference
                                                       (reason-code
                                                        (if server-reference #x9C #x98))
                                                       reason-string)
  "Disconnect CLIENT-ID with a DISCONNECT carrying REASON-CODE (default 0x98,
Administrative action) and optional REASON-STRING. Its session continues as its
session expiry says, and its will is published. Returns true if the client was
connected.

SERVER-REFERENCE sends the client to another server (4.11): REASON-CODE is
then 0x9C (Use another server, the default) or 0x9D (Server moved)."
  (let ((properties (disconnect-properties reason-code server-reference reason-string)))
    (with-broker-lock (broker)
      (let* ((session (gethash client-id (broker-sessions broker)))
             (conn (and session (live-connection session))))
        (when conn
          (disconnect-connection conn reason-code properties)
          t)))))

(defun broker-redirect-clients (broker server-reference &key permanent reason-string)
  "Send every connected client to another server (4.11): disconnect it with a
DISCONNECT carrying SERVER-REFERENCE and 0x9C (Use another server) or, if
PERMANENT, 0x9D (Server moved). To drain a broker, set BROKER-REDIRECT first so
that clients connecting afterwards are sent there too. Returns how many clients
were disconnected."
  (let* ((reason-code (if permanent #x9D #x9C))
         (properties (disconnect-properties reason-code server-reference reason-string)))
    (with-broker-lock (broker)
      (let ((conns (loop for c being the hash-keys of (broker-connections broker)
                         when (eq (conn-state c) :connected) collect c)))
        (dolist (conn conns)
          (disconnect-connection conn reason-code properties))
        (length conns)))))

(defun broker-delete-session (broker client-id)
  "Discard CLIENT-ID's session, disconnecting the client (0x98) if it is
connected. A pending will is published, as when a session ends. Returns true
if there was a session."
  (with-broker-lock (broker)
    (let ((session (gethash client-id (broker-sessions broker))))
      (when session
        (let ((conn (live-connection session)))
          (if conn
              ;; Ends the session when the connection is detached.
              (progn (setf (session-expiry-interval session) 0)
                     (conn-close conn #x98))
              (end-session broker session)))
        t))))

(defun broker-retained-messages (broker &optional (filter "#"))
  "The retained MESSAGEs on topics FILTER matches, sorted by topic. As with
subscriptions, # does not match topics starting with $."
  (with-broker-lock (broker)
    (mapcar #'stored-message-message (live-retained broker filter))))

(defun broker-clear-retained (broker &optional (filter "#"))
  "Delete the retained messages on topics FILTER matches. Returns how many."
  (with-broker-lock (broker)
    (let ((gone (live-retained broker filter)))
      (dolist (stored gone)
        (set-retained broker (message-topic (stored-message-message stored)) nil))
      (length gone))))
