;;;; client.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT v5 client.
;;;;
;;;; Threads per connected client:
;;;;   reader     reads and dispatches packets; owns closing the transport
;;;;   keepalive  sends PINGREQ and detects a dead connection
;;;;   delivery   runs the ON-MESSAGE handler, then sends the acknowledgement,
;;;;              so acknowledgements leave in the order messages arrived
;;;;   reconnect  (only while reconnecting)
;;;;
;;;; All client state is guarded by the client's LOCK. Sends go through the
;;;; transport's send lock; the order is always client lock, then send lock.

(in-package #:mqtt5)

;;; Outstanding operations (QoS 1/2 publishes, subscribes, unsubscribes,
;;; re-authentication and requests).

(defstruct (op (:constructor make-op (kind &key packet-id packet)))
  kind
  packet-id
  packet
  (state :queued)            ; publish: :storing (session store) :queued :sent :pubrel
  (done nil)
  (result nil)
  (error nil)
  (seq 0))

(defclass client ()
  (;; Configuration
   (host :initarg :host :initform "localhost" :reader client-host)
   (port :initarg :port :initform nil :reader client-port)
   (tls :initarg :tls :initform nil :reader client-tls)
   (websocket :initarg :websocket :initform nil :reader client-websocket)
   (websocket-headers :initarg :websocket-headers :initform nil
                      :reader client-websocket-headers)
   (proxy :initarg :proxy :initform nil :reader client-proxy)
   ;; The servers to try, as SERVER-SPECs, and the index of the one in use.
   ;; HOST, PORT, TLS, WEBSOCKET and PROXY above are that server's settings,
   ;; except that following a Server Reference (4.11) changes HOST and PORT.
   (servers :initarg :servers :initform nil :reader client-servers)
   (server-index :initform 0 :accessor client-server-index)
   (client-id :initarg :client-id :initform "" :accessor client-client-id)
   (clean-start :initarg :clean-start :initform t :reader client-clean-start)
   (keep-alive :initarg :keep-alive :initform 60 :reader client-keep-alive)
   (session-expiry-interval :initarg :session-expiry-interval :initform 0
                            :accessor client-session-expiry-interval)
   (username :initarg :username :initform nil :reader client-username)
   (password :initarg :password :initform nil :reader client-password)
   (will :initarg :will :initform nil :reader client-will)
   (user-properties :initarg :user-properties :initform nil :reader client-user-properties)
   (receive-maximum :initarg :receive-maximum :initform 65535 :reader client-receive-maximum)
   (maximum-packet-size :initarg :maximum-packet-size :initform nil
                        :reader client-maximum-packet-size)
   (topic-alias-maximum :initarg :topic-alias-maximum :initform 16
                        :reader client-topic-alias-maximum)
   (auto-topic-alias :initarg :auto-topic-alias :initform nil :reader client-auto-topic-alias)
   (request-response-information :initarg :request-response-information :initform nil
                                 :reader client-request-response-information)
   (request-problem-information :initarg :request-problem-information :initform t
                                :reader client-request-problem-information)
   (authentication-method :initarg :authentication-method :initform nil
                          :reader client-authentication-method)
   (authentication-data :initarg :authentication-data :initform nil
                        :reader client-authentication-data)
   (auth-handler :initarg :auth-handler :initform nil :reader client-auth-handler)
   (on-message :initarg :on-message :initform nil :accessor client-on-message)
   (on-connect :initarg :on-connect :initform nil :accessor client-on-connect)
   (on-disconnect :initarg :on-disconnect :initform nil :accessor client-on-disconnect)
   (auto-reconnect :initarg :auto-reconnect :initform nil :reader client-auto-reconnect)
   (reconnect-delay :initarg :reconnect-delay :initform 1 :reader client-reconnect-delay)
   (max-reconnect-delay :initarg :max-reconnect-delay :initform 30
                        :reader client-max-reconnect-delay)
   (resubscribe :initarg :resubscribe :initform t :reader client-resubscribe)
   (connect-timeout :initarg :connect-timeout :initform 30 :reader client-connect-timeout)
   (operation-timeout :initarg :operation-timeout :initform 30
                      :reader client-operation-timeout)
   (max-queued-messages :initarg :max-queued-messages :initform 10000
                        :reader client-max-queued-messages)
   (write-timeout :initarg :write-timeout :initform 30 :reader client-write-timeout)
   (session-store :initarg :session-store :initform nil :reader client-session-store)
   ;; Runtime state
   (store-open :initform nil :accessor client-store-open)
   ;; Publishes in the session store: packet id -> (op . encoded PUBLISH).
   (stored-ops :initform (make-hash-table) :reader client-stored-ops)
   (lock :initform (bt:make-recursive-lock "mqtt5 client") :reader client-lock)
   (cv :initform (bt:make-condition-variable) :reader client-cv)
   (transport :initform nil :accessor client-transport)
   (state :initform :disconnected :accessor client-state)
   (generation :initform 0 :accessor client-generation)
   (stopping :initform nil :accessor client-stopping)
   (ever-connected :initform nil :accessor client-ever-connected)
   (session-present :initform nil :accessor client-session-present)
   (connack-properties :initform nil :accessor client-connack-properties)
   (effective-keep-alive :initform 0 :accessor client-effective-keep-alive)
   (server-receive-maximum :initform 65535 :accessor client-server-receive-maximum)
   (server-maximum-packet-size :initform nil :accessor client-server-maximum-packet-size)
   (server-topic-alias-maximum :initform 0 :accessor client-server-topic-alias-maximum)
   (server-maximum-qos :initform 2 :accessor client-server-maximum-qos)
   (server-retain-available :initform t :accessor client-server-retain-available)
   (next-packet-id :initform 0 :accessor client-next-packet-id)
   (next-seq :initform 0 :accessor client-next-seq)
   (ops :initform (make-hash-table) :reader client-ops)          ; packet-id -> op
   (queue :initform (make-fifo) :reader client-queue)             ; publish ops not yet sent
   (sent-count :initform 0 :accessor client-sent-count)
   (requests :initform (make-hash-table :test 'equal) :reader client-requests)
   (response-topics :initform (make-hash-table :test 'equal) :reader client-response-topics)
   (reauth-op :initform nil :accessor client-reauth-op)
   (inbound-qos2 :initform (make-hash-table) :reader client-inbound-qos2)
   (inbound-unacked :initform 0 :accessor client-inbound-unacked)
   (inbound-aliases :initform (make-hash-table) :reader client-inbound-aliases)
   (outbound-aliases :initform (make-hash-table :test 'equal) :reader client-outbound-aliases)
   (subscriptions :initform (make-hash-table :test 'equal) :reader client-subscriptions)
   ;; SUBSCRIBE :HANDLERs: full filter -> (filter-to-match . function).
   (handlers :initform (make-hash-table :test 'equal) :reader client-handlers)
   (last-send :initform 0 :accessor client-last-send)
   (ping-sent-at :initform nil :accessor client-ping-sent-at)
   (delivery-mailbox :initform (make-mailbox) :reader client-delivery-mailbox)
   ;; Items (message ack id gen) for RECEIVE-MESSAGE, which sends the ack.
   (user-queue :initform (make-mailbox) :reader client-user-queue)
   ;; Acks for queued items go out in arrival order (4.6): ACK-LOCK covers
   ;; sending one and the count of queued items whose ack is still owed.
   (ack-lock :initform (bt:make-lock "mqtt5 client acks") :reader client-ack-lock)
   (queued-unacked :initform 0 :accessor client-queued-unacked)
   ;; QoS 0 PUBLISH packets made while reconnecting, sent once reconnected.
   (qos0-queue :initform (make-fifo) :reader client-qos0-queue)
   (reader-thread :initform nil :accessor client-reader-thread)
   (keepalive-thread :initform nil :accessor client-keepalive-thread)
   (delivery-thread :initform nil :accessor client-delivery-thread)
   (reconnect-thread :initform nil :accessor client-reconnect-thread)))

(defmethod print-object ((c client) stream)
  (print-unreadable-object (c stream :type t :identity t)
    (format stream "~s ~a:~a ~(~a~)" (client-client-id c) (client-host c)
            (client-effective-port c) (client-state c))))

(defun make-client (&rest initargs &key host port tls client-id clean-start keep-alive
                                        session-expiry-interval username password will
                                        user-properties receive-maximum
                                        maximum-packet-size topic-alias-maximum
                                        auto-topic-alias request-response-information
                                        request-problem-information
                                        authentication-method authentication-data
                                        auth-handler on-message on-connect on-disconnect
                                        auto-reconnect reconnect-delay max-reconnect-delay
                                        resubscribe connect-timeout operation-timeout
                                        max-queued-messages write-timeout websocket
                                        websocket-headers url session-store servers proxy)
  "Create an MQTT v5 client. Nothing happens on the network until CONNECT.

HOST, PORT        Broker address. PORT defaults to 1883, or 8883 with TLS; with
                  WEBSOCKET, 80, or 443 with TLS.
TLS               NIL, T, a TLS-OPTIONS, or a plist of MAKE-TLS-OPTIONS arguments.
WEBSOCKET         Connect over WebSocket (MQTT section 6): T for the path
                  \"/mqtt\", or a path string. With TLS, this is wss.
WEBSOCKET-HEADERS  Extra headers for the WebSocket opening handshake, an
                  alist of (name . value), such as an Authorization header.
URL               mqtt://, mqtts://, ws:// or wss://, with an optional
                  user:password@, :port and (WebSocket) path. Sets HOST, PORT,
                  TLS, WEBSOCKET, USERNAME and PASSWORD unless they are given
                  explicitly. For wss://, TLS defaults to T (verify the server
                  against the system store); pass :TLS to configure it.
SERVERS           Instead of HOST, PORT or URL, a list of servers to try in
                  turn (see CONNECT). Each is a URL string as for URL, a list
                  (host [port]), or a plist (:host :port :tls :websocket :proxy
                  :username :password). TLS, WEBSOCKET and PROXY are the
                  defaults for entries that do not set them; a URL sets TLS
                  and WEBSOCKET itself, using TLS's options for mqtts:// and
                  wss://. A user name and password in an entry replace
                  USERNAME and PASSWORD when connecting to that server.
PROXY             Connect through a proxy: a URL http://[user:password@]host[:port]
                  (HTTP CONNECT), socks5://... (SOCKS5, host names resolved
                  locally) or socks5h://... (resolved by the proxy); a plist
                  of MAKE-PROXY arguments; or :ENVIRONMENT to use the
                  ALL_PROXY and NO_PROXY environment variables. TLS and
                  WebSocket run through the tunnel.
CLIENT-ID         String; empty asks the server to assign one.
CLEAN-START       Discard any existing session at the server (default T).
KEEP-ALIVE        Seconds; 0 disables keep alive.
SESSION-EXPIRY-INTERVAL  Seconds the server keeps the session after the
                  connection closes; #xFFFFFFFF means never expire.
USERNAME, PASSWORD  Credentials. PASSWORD may be a string or octets.
WILL              Plist (:topic :payload :qos :retain :properties); properties
                  may include :will-delay-interval.
USER-PROPERTIES   Alist of (name . value) sent in CONNECT.
RECEIVE-MAXIMUM, MAXIMUM-PACKET-SIZE, TOPIC-ALIAS-MAXIMUM  Limits advertised
                  to the server for traffic it sends us.
AUTO-TOPIC-ALIAS  Assign topic aliases to outgoing PUBLISH packets when the
                  server allows it.
AUTHENTICATION-METHOD, AUTHENTICATION-DATA, AUTH-HANDLER  Enhanced
                  authentication. AUTH-HANDLER is called as (client method
                  data reason-code) for each server AUTH challenge and returns
                  the response data.
ON-MESSAGE        (lambda (client message)). Without it, messages are queued for
                  RECEIVE-MESSAGE, and a QoS 1 or 2 message is acknowledged
                  when RECEIVE-MESSAGE returns it, so a slow consumer slows
                  the server down through RECEIVE-MAXIMUM.
ON-CONNECT        (lambda (client session-present)).
ON-DISCONNECT     (lambda (client condition-or-nil)). Also called when
                  AUTO-RECONNECT gives up, with the refusal.
AUTO-RECONNECT    Reconnect with exponential backoff and jitter (RECONNECT-DELAY
                  up to MAX-RECONNECT-DELAY seconds) after an unexpected
                  disconnect. Gives up on a refusal retrying cannot change
                  (such as 0x86 Bad User Name or Password), and follows a
                  Server Reference (4.11). Meanwhile publishes are queued, and
                  SUBSCRIBE and UNSUBSCRIBE wait for the connection.
RESUBSCRIBE       After reconnecting without a session, re-send subscriptions.
CONNECT-TIMEOUT, OPERATION-TIMEOUT  Seconds.
MAX-QUEUED-MESSAGES  Limit on QoS 0 messages waiting for RECEIVE-MESSAGE, and
                  on QoS 0 publishes waiting for a reconnection; beyond it
                  they are dropped. (QoS 1 and 2 are bounded by flow control.)
WRITE-TIMEOUT     Seconds a send may make no progress before the connection is
                  treated as lost (default 30; NIL waits forever). A server
                  that stops reading would otherwise block the client, keep
                  alive included, until TCP gives up.
SESSION-STORE     A store (MAKE-FILE-STORE, MAKE-MEMORY-STORE) in which to keep
                  the client's session state, so that a new client on the same
                  store, after a crash or restart, resends unacknowledged QoS
                  1/2 publishes and recognises QoS 2 duplicates (4.1). Use it
                  with CLEAN-START NIL and a SESSION-EXPIRY-INTERVAL. CONNECT
                  opens the store and DISCONNECT closes it."
  (declare (ignore tls client-id clean-start keep-alive session-expiry-interval
                   username password will user-properties receive-maximum
                   maximum-packet-size topic-alias-maximum auto-topic-alias
                   request-response-information request-problem-information
                   authentication-method authentication-data auth-handler on-message
                   on-connect on-disconnect auto-reconnect reconnect-delay
                   max-reconnect-delay resubscribe connect-timeout operation-timeout
                   max-queued-messages write-timeout websocket session-store))
  (loop for (name . value) in websocket-headers do (check-header name value))
  (when (and servers (or host port url))
    (error 'mqtt-error :message "give either :SERVERS or :HOST, :PORT and :URL, not both"))
  (check-proxy-spec proxy)
  ;; Explicit arguments come first, so they win over what the URL says.
  (apply #'make-instance 'client
         (append (loop for (k v) on initargs by #'cddr unless (eq k :url) append (list k v))
                 (and url (parse-mqtt-url url)))))

(defun percent-decode (string)
  (with-output-to-string (out)
    (loop with i = 0
          while (< i (length string))
          do (let ((c (char string i)))
               (if (and (char= c #\%) (<= (+ i 3) (length string))
                        (digit-char-p (char string (+ i 1)) 16)
                        (digit-char-p (char string (+ i 2)) 16))
                   (progn (write-char (code-char (parse-integer string :start (+ i 1)
                                                                       :end (+ i 3) :radix 16))
                                      out)
                          (incf i 3))
                   (progn (write-char c out) (incf i)))))))

(defun parse-mqtt-url (url)
  "MAKE-CLIENT arguments for URL: mqtt://, mqtts:// (TLS), ws:// or wss://
(WebSocket, path /mqtt unless the URL gives one), with an optional
user:password@ and :port. IPv6 addresses go in brackets."
  (flet ((bad (why) (error 'mqtt-error :message (format nil "bad MQTT URL ~s: ~a" url why))))
    (let* ((sep (or (search "://" url) (bad "no scheme")))
           (scheme (string-downcase (subseq url 0 sep)))
           (rest (subseq url (+ sep 3)))
           (slash (position #\/ rest))
           (authority (subseq rest 0 slash))
           (path (and slash (subseq rest slash)))
           (at (position #\@ authority :from-end t))
           (userinfo (and at (subseq authority 0 at)))
           (hostport (if at (subseq authority (1+ at)) authority))
           (host nil) (port nil) (args '()))
      (unless (member scheme '("mqtt" "mqtts" "ws" "wss") :test #'string=)
        (bad "scheme must be mqtt, mqtts, ws or wss"))
      ;; Host, bracketed for IPv6, then an optional port.
      (let ((port-start
              (if (and (plusp (length hostport)) (char= (char hostport 0) #\[))
                  (let ((close (or (position #\] hostport) (bad "unclosed ["))))
                    (setf host (subseq hostport 1 close))
                    (and (< (1+ close) (length hostport))
                         (if (char= (char hostport (1+ close)) #\:)
                             (+ close 2)
                             (bad "junk after ]"))))
                  (let ((colon (position #\: hostport)))
                    (setf host (subseq hostport 0 colon))
                    (and colon (1+ colon))))))
        (when port-start
          (let ((digits (subseq hostport port-start)))
            (unless (and (plusp (length digits)) (every #'digit-char-p digits)
                         (<= 1 (parse-integer digits) 65535))
              (bad "bad port"))
            (setf port (parse-integer digits)))))
      (when (zerop (length host)) (bad "no host"))
      (when (and path (member scheme '("mqtt" "mqtts") :test #'string=)
                 (string/= path "/"))
        (bad "mqtt:// and mqtts:// URLs have no path"))
      (setf args (list :host host))
      (when port (setf args (list* :port port args)))
      (when (member scheme '("mqtts" "wss") :test #'string=)
        (setf args (list* :tls t args)))
      (when (member scheme '("ws" "wss") :test #'string=)
        (setf args (list* :websocket (if (and path (string/= path "")) path "/mqtt") args)))
      (when userinfo
        (let ((colon (position #\: userinfo)))
          (setf args (list* :username (percent-decode (subseq userinfo 0 colon)) args))
          (when colon
            (setf args (list* :password (percent-decode (subseq userinfo (1+ colon))) args)))))
      args)))

(defstruct (server-spec (:constructor make-server-spec
                            (host port tls websocket proxy username password)))
  "One entry of a client's server list."
  host port tls websocket proxy username password)

(defun normalize-server (entry tls websocket proxy)
  "A SERVER-SPEC for an entry of MAKE-CLIENT's :SERVERS, with TLS, WEBSOCKET
and PROXY as defaults."
  (flet ((spec (host port tls websocket proxy username password)
           (unless (and (stringp host) (plusp (length host)))
             (error 'mqtt-error :message (format nil "bad server ~s: no host" entry)))
           (unless (typep port '(or null (integer 1 65535)))
             (error 'mqtt-error :message (format nil "bad server ~s: bad port" entry)))
           (check-proxy-spec proxy)
           (make-server-spec host port tls websocket proxy username password)))
    (cond ((stringp entry)
           (let ((args (parse-mqtt-url entry)))
             (spec (getf args :host) (getf args :port)
                   (and (getf args :tls) (or tls t))
                   (getf args :websocket)
                   proxy (getf args :username) (getf args :password))))
          ((and (consp entry) (keywordp (first entry)))
           (destructuring-bind (&key host port (tls tls) (websocket websocket) (proxy proxy)
                                  username password)
               entry
             (spec host port tls websocket proxy username password)))
          ((and (consp entry) (<= 1 (length entry) 2))
           (spec (first entry) (second entry) tls websocket proxy nil nil))
          (t (error 'mqtt-error :message (format nil "bad server ~s" entry))))))

(defmethod initialize-instance :after ((client client) &key)
  (with-slots (host port tls websocket proxy servers) client
    (setf servers (if servers
                      (mapcar (lambda (entry) (normalize-server entry tls websocket proxy))
                              servers)
                      (list (make-server-spec host port tls websocket proxy nil nil)))))
  (use-server client 0))

(defun use-server (client index)
  "Point CLIENT at its INDEXth server."
  (let ((spec (nth index (client-servers client))))
    (setf (client-server-index client) index)
    (with-slots (host port tls websocket proxy) client
      (setf host (server-spec-host spec)
            port (server-spec-port spec)
            tls (server-spec-tls spec)
            websocket (server-spec-websocket spec)
            proxy (server-spec-proxy spec)))))

(defun next-server (client)
  "Point CLIENT at the server after the current one in its list."
  (use-server client (mod (1+ (client-server-index client))
                          (length (client-servers client)))))

(defun client-current-server (client)
  "The host and port of the server CLIENT is connected to, or, when it is not
connected, the one it tried last or will try next; and, as a third value, the
index in :SERVERS of the entry it came from (after following a Server
Reference, the host and port are the referenced server's)."
  (values (client-host client) (client-effective-port client)
          (client-server-index client)))

(defun client-effective-port (client)
  (or (client-port client)
      (if (client-websocket client)
          (if (client-tls client) 443 80)
          (if (client-tls client) 8883 1883))))

(defun client-websocket-path (client)
  (let ((ws (client-websocket client)))
    (if (stringp ws) ws (and ws "/mqtt"))))

(defun connectedp (client)
  (eq (client-state client) :connected))

(defun client-server-property (client name)
  "A property from the server's CONNACK, e.g. :MAXIMUM-QOS."
  (getf (client-connack-properties client) name))

(defmacro with-client-lock ((client) &body body)
  `(bt:with-recursive-lock-held ((client-lock ,client)) ,@body))

(defun notify (client)
  (cv-broadcast (client-cv client)))

;;; ------------------------------------------------------------------
;;; Sending

(defun %send (client packet &key transport)
  "Encode and send PACKET on the current (or given) transport."
  (let ((tr (or transport (client-transport client))))
    (unless tr (error 'not-connected))
    (let* ((octets (encode-packet packet))
           (limit (client-server-maximum-packet-size client)))
      (when (and limit (> (length octets) limit))
        (error 'packet-too-large :size (length octets) :limit limit))
      (transport-send-octets tr octets)
      (setf (client-last-send client) (now))
      packet)))

(defun apply-outbound-alias (client packet)
  "Return PACKET, or a copy using a topic alias. Call with the client lock held,
and send the result before releasing it."
  (let ((max (client-server-topic-alias-maximum client)))
    (if (or (not (client-auto-topic-alias client)) (zerop max))
        packet
        (let* ((topic (packet-topic packet))
               (aliases (client-outbound-aliases client))
               (alias (gethash topic aliases)))
          (flet ((copy (new-topic)
                   (make-instance 'publish-packet
                                  :dup (packet-dup packet) :qos (packet-qos packet)
                                  :retain (packet-retain packet) :topic new-topic
                                  :id (packet-id packet) :payload (packet-payload packet)
                                  :properties (list* :topic-alias alias
                                                     (packet-properties packet)))))
            (cond (alias (copy ""))
                  ((< (hash-table-count aliases) max)
                   (setf alias (1+ (hash-table-count aliases))
                         (gethash topic aliases) alias)
                   (copy topic))
                  (t packet)))))))

(defun %send-publish (client packet)
  (with-client-lock (client)
    (%send client (apply-outbound-alias client packet))))

;;; ------------------------------------------------------------------
;;; Packet identifiers and operations

(defun allocate-packet-id (client)
  "Find a free packet identifier. Call with the lock held; waits if all 65535
are in use."
  (loop
    (let ((ops (client-ops client)))
      (when (< (hash-table-count ops) 65535)
        (loop
          (let ((id (1+ (mod (client-next-packet-id client) 65535))))
            (setf (client-next-packet-id client) id)
            (unless (or (gethash id ops) (gethash id (client-stored-ops client)))
              (return-from allocate-packet-id id)))))
      (bt:condition-wait (client-cv client) (client-lock client) :timeout 1))))

(defun register-op (client op)
  (setf (op-seq op) (incf (client-next-seq client)))
  (when (op-packet-id op)
    (setf (gethash (op-packet-id op) (client-ops client)) op))
  op)

(defun finish-op (client op &key result error)
  "Complete OP. Call with the lock held."
  (unless (op-done op)
    (setf (op-done op) t
          (op-result op) result
          (op-error op) error)
    (when (op-packet-id op)
      (when (eq (gethash (op-packet-id op) (client-ops client)) op)
        (remhash (op-packet-id op) (client-ops client))))
    (when (and (eq (op-kind op) :publish) (member (op-state op) '(:sent :pubrel)))
      (decf (client-sent-count client)))
    (notify client)))

(defun wait-op (client op timeout)
  "Wait for OP to finish. Returns its result or signals its error. On timeout
signals MQTT-TIMEOUT with the restart CONTINUE-WAITING; the operation stays
registered meanwhile, so a late acknowledgement still completes it."
  (let ((timeout (or timeout (client-operation-timeout client))))
    (loop
      (let* ((deadline (and timeout (+ (now) timeout)))
             (done (with-client-lock (client)
                     (loop until (op-done op)
                           do (let ((remaining (and deadline (- deadline (now)))))
                                (when (and remaining (<= remaining 0))
                                  (return))
                                (bt:condition-wait (client-cv client) (client-lock client)
                                                   :timeout (if remaining (min remaining 1) 1))))
                     (op-done op))))
        (when done (return))
        ;; Signalled without the client lock, so a handler or the debugger
        ;; can take its time without stalling the reader thread.
        (restart-case (error 'mqtt-timeout :operation (op-kind op))
          (continue-waiting (&optional seconds)
            :report (lambda (s)
                      (format s "Keep waiting for the ~(~a~)." (op-kind op)))
            (when seconds (setf timeout seconds))))))
    (if (op-error op)
        (error (op-error op))
        (op-result op))))

(defun pump-queue (client)
  "Send queued publishes while the server's receive maximum allows. Call with
the lock held."
  (loop while (and (eq (client-state client) :connected)
                   (< (client-sent-count client) (client-server-receive-maximum client))
                   (not (fifo-empty-p (client-queue client))))
        do (let ((op (fifo-pop (client-queue client))))
             (unless (op-done op)
               (setf (op-state op) :sent)
               (incf (client-sent-count client))
               (store-op-sent client op)
               (handler-case (%send-publish client (op-packet op))
                 (packet-too-large (e)
                   (forget-op client op)
                   (finish-op client op :error e))
                 (mqtt-error ()
                   ;; Connection failed; the reader will notice. The op stays
                   ;; outstanding and is retried if the session survives.
                   (return)))))))

;;; ------------------------------------------------------------------
;;; Connecting

(defun build-connect-packet (client &key clean-start)
  (let* ((will (client-will client))
         ;; A server list entry's own credentials win.
         (spec (nth (client-server-index client) (client-servers client)))
         (username (or (server-spec-username spec) (client-username client)))
         (password (if (server-spec-username spec)
                       (server-spec-password spec)
                       (client-password client)))
         (props (append
                 (let ((sei (client-session-expiry-interval client)))
                   (when (and sei (plusp sei)) (list :session-expiry-interval sei)))
                 (unless (= (client-receive-maximum client) 65535)
                   (list :receive-maximum (client-receive-maximum client)))
                 (when (client-maximum-packet-size client)
                   (list :maximum-packet-size (client-maximum-packet-size client)))
                 (when (plusp (client-topic-alias-maximum client))
                   (list :topic-alias-maximum (client-topic-alias-maximum client)))
                 (when (client-request-response-information client)
                   (list :request-response-information 1))
                 (unless (client-request-problem-information client)
                   (list :request-problem-information 0))
                 (when (client-authentication-method client)
                   (list :authentication-method (client-authentication-method client)))
                 (when (client-authentication-data client)
                   (list :authentication-data (payload-octets (client-authentication-data client))))
                 (when (client-user-properties client)
                   (list :user-properties (client-user-properties client))))))
    (make-instance 'connect-packet
                   :clean-start clean-start
                   :keep-alive (client-keep-alive client)
                   :client-id (or (client-client-id client) "")
                   :properties props
                   :username username
                   :password (and password (payload-octets password))
                   :will-topic (getf will :topic)
                   :will-payload (and will (payload-octets (getf will :payload)))
                   :will-qos (getf will :qos 0)
                   :will-retain (getf will :retain)
                   :will-properties (getf will :properties))))

(defun answer-auth-challenge (client transport packet)
  (let ((handler (client-auth-handler client))
        (method (getf (packet-properties packet) :authentication-method)))
    (unless (and handler method (equal method (client-authentication-method client)))
      (protocol-violation "unexpected AUTH packet"))
    (let ((data (funcall handler client method
                         (getf (packet-properties packet) :authentication-data)
                         (packet-reason-code packet))))
      (%send client (make-instance 'auth-packet
                                   :reason-code #x18
                                   :properties (list* :authentication-method method
                                                      (when data
                                                        (list :authentication-data
                                                              (payload-octets data)))))
             :transport transport))))

(defun handshake (client transport clean-start)
  "Send CONNECT and read until CONNACK, answering AUTH challenges."
  ;; Limits learned from a previous connection do not apply to this one.
  (setf (client-server-maximum-packet-size client) nil)
  (%send client (build-connect-packet client :clean-start clean-start) :transport transport)
  (with-timeout-watchdog ((client-connect-timeout client)
                          (lambda () (transport-shutdown transport)))
    (loop
      (let ((packet (transport-read-packet
                     transport :maximum-packet-size (client-maximum-packet-size client))))
        (typecase packet
          (null (error 'connection-lost
                       :message "connection closed before CONNACK"))
          (connack-packet (return packet))
          (auth-packet
           (unless (= (packet-reason-code packet) #x18)
             (protocol-violation "AUTH with reason 0x~2,'0x during connect"
                                 (packet-reason-code packet)))
           (answer-auth-challenge client transport packet))
          (disconnect-packet
           (error 'disconnected-by-server :reason-code (packet-reason-code packet)
                                          :properties (packet-properties packet)))
          (t (protocol-violation "expected CONNACK, got ~a" (packet-kind packet))))))))

(defun %connect (client &key reconnect)
  (let* ((transport (watch-writes (open-transport (client-host client)
                                                 (client-effective-port client)
                                                 :tls (client-tls client)
                                                 :connect-timeout (client-connect-timeout client)
                                                 :websocket (client-websocket-path client)
                                                 :websocket-headers
                                                 (client-websocket-headers client)
                                                 :proxy (ensure-proxy (client-proxy client)
                                                                      (client-host client)))
                                 (client-write-timeout client)))
         (clean-start (if reconnect nil (client-clean-start client)))
         (connack nil)
         (ok nil))
    (unwind-protect
         (progn
           (setf connack
                 (handler-case (handshake client transport clean-start)
                   (mqtt-protocol-violation (e)
                     (ignore-errors
                      (%send client (make-instance 'disconnect-packet
                                                   :reason-code (error-reason-code e))
                             :transport transport))
                     (error e))
                   ;; A reset or similar while waiting for CONNACK.
                   ((or stream-error usocket:socket-error) (e)
                     (error 'connection-lost :message (princ-to-string e)))))
           (when (reason-code-error-p (packet-reason-code connack))
             (error 'connection-refused :reason-code (packet-reason-code connack)
                                        :properties (packet-properties connack)))
           (setf ok t))
      (unless ok (transport-close transport)))
    (establish client transport connack reconnect)
    (values client (packet-session-present connack))))

(defun discard-session-state (client)
  "The server has no session for us: drop acknowledgement state and fail
publishes that were already sent (MQTT-3.2.2-5). Unsent publishes stay queued."
  (clrhash (client-inbound-qos2 client))
  (store-inbound-qos2-clear client)
  (setf (client-inbound-unacked client) 0)
  (let ((ops (loop for op being the hash-values of (client-ops client) collect op)))
    (dolist (op ops)
      (when (and (eq (op-kind op) :publish) (member (op-state op) '(:sent :pubrel)))
        (forget-op client op)
        (finish-op client op :error (make-condition 'session-lost)))))
  (setf (client-sent-count client) 0))

(defun resend-inflight (client)
  "Session resumed: resend unacknowledged PUBLISH (with DUP) and PUBREL packets
in their original order (4.4)."
  (let ((ops (sort (loop for op being the hash-values of (client-ops client)
                         when (and (eq (op-kind op) :publish)
                                   (member (op-state op) '(:sent :pubrel)))
                           collect op)
                   #'< :key #'op-seq)))
    (dolist (op ops)
      (handler-case
          (ecase (op-state op)
            (:sent
             (setf (packet-dup (op-packet op)) t)
             (%send client (op-packet op)))
            (:pubrel
             (%send client (make-instance 'pubrel-packet :id (op-packet-id op)))))
        (mqtt-error () (return))))))

(defun establish (client transport connack reconnect)
  (let ((props (packet-properties connack))
        (session-present (packet-session-present connack))
        (gen nil))
    (with-client-lock (client)
      (when (and reconnect (client-stopping client))
        ;; DISCONNECT was called while this reconnection was in progress.
        (ignore-errors (%send client (make-instance 'disconnect-packet) :transport transport))
        (transport-close transport)
        (return-from establish nil))
      (setf (client-transport client) transport
            (client-state client) :connected
            gen (incf (client-generation client))
            (client-session-present client) session-present
            (client-connack-properties client) props
            (client-server-receive-maximum client) (getf props :receive-maximum 65535)
            (client-server-maximum-packet-size client) (getf props :maximum-packet-size)
            (client-server-topic-alias-maximum client) (getf props :topic-alias-maximum 0)
            (client-server-maximum-qos client) (getf props :maximum-qos 2)
            (client-server-retain-available client) (= 1 (getf props :retain-available 1))
            (client-effective-keep-alive client) (getf props :server-keep-alive
                                                       (client-keep-alive client))
            (client-last-send client) (now)
            (client-ping-sent-at client) nil)
      (let ((assigned (getf props :assigned-client-identifier)))
        (when assigned
          (setf (client-client-id client) assigned)
          (store-client-id client)))
      (let ((sei (getf props :session-expiry-interval)))
        (when sei (setf (client-session-expiry-interval client) sei)))
      (clrhash (client-inbound-aliases client))
      (clrhash (client-outbound-aliases client))
      ;; Requeue publishes in original order: unsent ones go after resends.
      (if session-present
          (resend-inflight client)
          (discard-session-state client))
      ;; QoS 1 messages we had not yet acknowledged will be resent by the
      ;; server; only QoS 2 messages awaiting PUBREL still count against our
      ;; receive maximum.
      (setf (client-inbound-unacked client)
            (hash-table-count (client-inbound-qos2 client)))
      (let ((queued (sort (loop for op being the hash-values of (client-ops client)
                                when (and (eq (op-kind op) :publish)
                                          (eq (op-state op) :queued))
                                  collect op)
                          #'< :key #'op-seq)))
        (fifo-clear (client-queue client))
        (dolist (op queued) (fifo-push (client-queue client) op)))
      (unless (client-delivery-thread client)
        (setf (client-delivery-thread client)
              (spawn "mqtt5 client delivery" (lambda () (delivery-loop client)))))
      (setf (client-reader-thread client)
            (spawn "mqtt5 client reader" (lambda () (reader-loop client transport gen))))
      (when (plusp (client-effective-keep-alive client))
        (setf (client-keepalive-thread client)
              (spawn "mqtt5 client keepalive" (lambda () (keepalive-loop client gen)))))
      (setf (client-ever-connected client) t)
      (pump-queue client)
      (send-queued-qos0 client)
      (when (and reconnect (not session-present) (client-resubscribe client))
        (resubscribe-all client))
      (notify client))
    (log-event :info "client ~a connected (session present: ~a)"
               (client-client-id client) session-present)
    (let ((fn (client-on-connect client)))
      (when fn
        (handler-case (funcall fn client session-present)
          (error (e) (log-event :error "on-connect handler: ~a" e)))))))

(defparameter +max-server-redirects+ 5
  "How many Server References (4.11) one CONNECT, or one reconnection, follows
before it stops.")

(defun client-server (client)
  "The (host . port) CLIENT connects to."
  (cons (client-host client) (client-effective-port client)))

(defun reference-server (client reference)
  "The (host . port) a Server Reference names. Without a port, that server's
default port."
  (multiple-value-bind (host port) (parse-server-reference reference)
    (cons host (or port (if (client-websocket client)
                            (if (client-tls client) 443 80)
                            (if (client-tls client) 8883 1883))))))

(defun redirect-server (client condition tried redirects)
  "The (host . port) CONDITION's Server Reference names, if CLIENT should
follow it: never to a server in TRIED (those already tried), so servers
referring to each other cannot keep it going round, and not once REDIRECTS
reaches +MAX-SERVER-REDIRECTS+."
  (let* ((reference (condition-server-reference condition))
         (server (and reference (ignore-errors (reference-server client reference)))))
    (and server
         (< redirects +max-server-redirects+)
         (not (member server tried :test #'equal))
         server)))

(defun move-client (client server)
  "Point CLIENT at SERVER, a (host . port)."
  (setf (slot-value client 'host) (car server)
        (slot-value client 'port) (cdr server)))

(defparameter +final-refusals+
  '(#x84 #x85 #x86 #x87 #x8A #x8C #x90 #x95 #x99 #x9A #x9B)
  "CONNACK reason codes that reconnecting cannot change: they concern the
client's own protocol version, identifier, credentials, authentication method
or will. Auto-reconnect gives up on them, and CONNECT does not try the next
server after one.")

(defun final-refusal-p (condition)
  (and (typep condition 'connection-refused)
       (member (condition-reason-code condition) +final-refusals+)))

(defun connect-round (client tried &key reconnect (escape (constantly nil)))
  "Try CLIENT's current server, then each other server in its list in turn,
until one accepts. Each server tried is pushed onto the cons TRIED's car. A
failure moves on to the next server, except a refusal that retrying cannot
change (+FINAL-REFUSALS+), one for which ESCAPE returns true, or the round's
last failure, which are signalled."
  (let ((n (length (client-servers client))))
    (dotimes (attempt n)
      (when (plusp attempt)
        (next-server client)
        (when (and reconnect (client-stopping client))
          (return-from connect-round nil)))
      (pushnew (client-server client) (car tried) :test #'equal)
      (block attempt
        (handler-bind ((error (lambda (e)
                                (unless (or (= attempt (1- n)) (final-refusal-p e)
                                            (funcall escape e))
                                  (log-event :warn "client ~a: ~a:~d failed (~a); trying ~
                                                    the next server"
                                             (client-client-id client) (client-host client)
                                             (client-effective-port client) e)
                                  (return-from attempt)))))
          (return-from connect-round (%connect client :reconnect reconnect)))))))

(defun connect (client)
  "Connect CLIENT to its broker, or to the first of its servers that accepts
(trying them in the order given). Returns the client and whether the server
resumed an existing session. Signals the last server's error if none
accepts, or at once a refusal that retrying cannot change (such as 0x86 Bad
User Name or Password), with the restart RETRY-CONNECT (try the servers
again, starting with the one that failed last), and USE-SERVER-REFERENCE when
the refusal names another server."
  (when (connectedp client)
    (error 'mqtt-error :message "client is already connected"))
  (setf (client-stopping client) nil)
  (with-client-lock (client)
    (open-session-store client))
  (use-server client 0)
  (let ((tried (list '())) (redirects 0))
    (flet ((redirect-allowed-p (condition)
             (redirect-server client condition (car tried) redirects)))
      (loop
        (restart-case (return-from connect (connect-round client tried))
          (retry-connect ()
            :report (lambda (s)
                      (format s "Connect to ~a:~d again~:[~;, then the other servers~]."
                              (client-host client) (client-effective-port client)
                              (rest (client-servers client)))))
          (use-server-reference (reference)
            :test redirect-allowed-p
            :report (lambda (s) (format s "Connect to the server the broker referred us to."))
            :interactive (lambda ()
                           (format *query-io* "Server reference (host[:port]): ")
                           (finish-output *query-io*)
                           (list (read-line *query-io*)))
            (let ((server (reference-server client reference)))
              (incf redirects)
              (move-client client server))))))))

(defun parse-server-reference (reference)
  "The host and port (or NIL) of the first entry in a space separated Server
Reference (4.11): host, host:port, [IPv6] or [IPv6]:port."
  (let* ((ref (let ((s (string-trim " " reference)))
                (subseq s 0 (or (position #\Space s) (length s)))))
         (close (and (plusp (length ref)) (char= (char ref 0) #\[) (position #\] ref)))
         (colon (if close
                    (and (< (1+ close) (length ref)) (char= (char ref (1+ close)) #\:)
                         (1+ close))
                    (and (= 1 (count #\: ref)) (position #\: ref)))))
    (flet ((bad (why)
             (error 'mqtt-error
                    :message (format nil "~a in server reference ~s" why reference))))
      (when (zerop (length ref)) (bad "no server"))
      (when (and close (< (1+ close) (length ref)) (not colon))
        (bad "junk after the address"))
      (let ((host (cond (close (subseq ref 1 close))
                        (colon (subseq ref 0 colon))
                        (t ref)))
            (port (when colon
                    (let ((digits (subseq ref (1+ colon))))
                      (unless (and (plusp (length digits)) (every #'digit-char-p digits))
                        (bad "bad port"))
                      (let ((n (parse-integer digits)))
                        (unless (<= 1 n 65535) (bad "port out of range"))
                        n)))))
        (when (zerop (length host)) (bad "no host"))
        (values host port)))))

;;; ------------------------------------------------------------------
;;; Connection loss and reconnection

(defun fail-operations (client condition &key keep-publishes)
  "Finish outstanding operations with CONDITION as their error. With
KEEP-PUBLISHES, QoS 1/2 publishes and queued QoS 0 publishes stay for the
next connection. Client lock held."
  (dolist (op (loop for op being the hash-values of (client-ops client) collect op))
    (unless (and keep-publishes (eq (op-kind op) :publish))
      (finish-op client op :error condition)))
  (unless keep-publishes
    (fifo-clear (client-queue client))
    (fifo-clear (client-qos0-queue client))
    (setf (client-sent-count client) 0)
    (maphash (lambda (k op)
               (declare (ignore k))
               (finish-op client op :error condition))
             (client-requests client))
    (clrhash (client-requests client)))
  (when (client-reauth-op client)
    (finish-op client (client-reauth-op client) :error condition)
    (setf (client-reauth-op client) nil)))

(defun run-on-disconnect (client reason)
  (let ((fn (client-on-disconnect client)))
    (when fn
      (handler-case (funcall fn client reason)
        (error (e) (log-event :error "on-disconnect handler: ~a" e))))))

(defun connection-ended (client transport gen reason)
  (transport-close transport)
  (let ((fire nil) (reconnect nil))
    (with-client-lock (client)
      (when (= gen (client-generation client))
        (setf fire t
              (client-state client) :disconnected
              (client-transport client) nil)
        (incf (client-generation client))
        (setf reconnect (and (client-auto-reconnect client) (not (client-stopping client))))
        (fail-operations client
                         (make-condition 'connection-lost
                                         :message (if reason
                                                      (princ-to-string reason)
                                                      "connection closed"))
                         :keep-publishes reconnect)
        (when reconnect
          (setf (client-reconnect-thread client)
                (spawn "mqtt5 client reconnect"
                       ;; A DISCONNECT may name another server to use (4.11).
                       (lambda () (reconnect-loop client :redirect reason)))))
        (notify client)))
    (when fire
      (log-event :info "client ~a disconnected: ~a" (client-client-id client) reason)
      (run-on-disconnect client reason))))

(defun reconnect-loop (client &key redirect)
  "Reconnect after an unexpected disconnect, backing off exponentially with
jitter between rounds. A round tries the current server, then the others in
the client's list in turn. REDIRECT is the condition that ended the
connection; if it carries a Server Reference, try that server first."
  (let ((delay (client-reconnect-delay client))
        (tried (list (list (client-server client))))
        (redirects 0))
    (loop
      (let ((server (and redirect (redirect-server client redirect (car tried) redirects))))
        (if server
            ;; Follow a Server Reference at once, without backing off.
            (progn (incf redirects)
                   (move-client client server)
                   (log-event :info "client ~a: following server reference to ~a:~d"
                              (client-client-id client) (car server) (cdr server)))
            ;; Interruptible sleep, for between half and all of DELAY so that
            ;; clients dropped together do not reconnect together.
            (with-client-lock (client)
              (let ((deadline (+ (now) (* delay (+ 0.5 (random 0.5))))))
                (setf delay (min (client-max-reconnect-delay client) (* 2 delay)))
                (loop until (or (client-stopping client) (>= (now) deadline))
                      do (bt:condition-wait (client-cv client) (client-lock client)
                                            :timeout (max 0.01 (- deadline (now)))))))))
      (setf redirect nil)
      (with-client-lock (client)
        (when (or (client-stopping client) (connectedp client))
          (return)))
      (handler-case
          (when (connect-round client tried
                               :reconnect t
                               ;; Leave the round to follow a Server Reference.
                               :escape (lambda (e)
                                         (redirect-server client e (car tried) redirects)))
            (return))
        (error (e)
          (log-event :warn "client ~a reconnect failed: ~a" (client-client-id client) e)
          (cond ((redirect-server client e (car tried) redirects)
                 (setf redirect e))
                ((final-refusal-p e)
                 (give-up-reconnecting client e)
                 (return))
                ;; The next round starts again where this one did.
                ((rest (client-servers client))
                 (next-server client))))))))

(defun give-up-reconnecting (client condition)
  "Stop reconnecting: fail everything waiting for the connection with
CONDITION and report it to ON-DISCONNECT."
  (with-client-lock (client)
    (setf (client-stopping client) t)
    (fail-operations client condition)
    (notify client))
  (log-event :error "client ~a: giving up reconnecting: ~a" (client-client-id client) condition)
  (run-on-disconnect client condition))

(defun keepalive-loop (client gen)
  (with-client-lock (client)
    (loop
      (when (or (/= gen (client-generation client)) (not (connectedp client)))
        (return))
      (let* ((ka (client-effective-keep-alive client))
             (now (now))
             (sent-at (client-ping-sent-at client)))
        (cond
          ((and sent-at (> (- now sent-at) ka))
           (log-event :warn "client ~a: no PINGRESP within ~ds" (client-client-id client) ka)
           (transport-shutdown (client-transport client)
                               (make-condition 'connection-lost
                                               :message (format nil "no PINGRESP within ~ds" ka)))
           (return))
          ((and (not sent-at) (>= (- now (client-last-send client)) ka))
           (handler-case
               (progn (%send client (make-instance 'pingreq-packet))
                      (setf (client-ping-sent-at client) (now)))
             (mqtt-error () (return)))))
        (bt:condition-wait (client-cv client) (client-lock client)
                           :timeout (max 0.05 (min 1 (/ ka 4))))))))

;;; ------------------------------------------------------------------
;;; Reading

(defun reader-loop (client transport gen)
  (let ((reason nil))
    (handler-case
        (loop for packet = (transport-read-packet
                            transport :maximum-packet-size (client-maximum-packet-size client))
              while packet
              do (handle-packet client packet gen))
      (mqtt-protocol-violation (e)
        (setf reason e)
        (log-event :warn "client ~a: ~a" (client-client-id client) e)
        (ignore-errors
         (%send client (make-instance 'disconnect-packet :reason-code (error-reason-code e))
                :transport transport)))
      (error (e)
        (setf reason e)))
    ;; A transport we shut down ourselves (keep alive, write timeout) ends
    ;; the read quietly; report why.
    (connection-ended client transport gen (or reason (transport-shut-reason transport)))))

(defgeneric handle-packet (client packet gen))

(defmethod handle-packet ((client client) (p packet) gen)
  (declare (ignore gen))
  (protocol-violation "unexpected ~a packet from server" (packet-kind p)))

(defmethod handle-packet ((client client) (p pingresp-packet) gen)
  (declare (ignore gen))
  (with-client-lock (client)
    (setf (client-ping-sent-at client) nil)))

(defmethod handle-packet ((client client) (p disconnect-packet) gen)
  (declare (ignore gen))
  (error 'disconnected-by-server :reason-code (packet-reason-code p)
                                 :properties (packet-properties p)))

(defmethod handle-packet ((client client) (p puback-packet) gen)
  (declare (ignore gen))
  (with-client-lock (client)
    (let ((op (gethash (packet-id p) (client-ops client))))
      (if (and op (eq (op-kind op) :publish) (eq (op-state op) :sent)
               (= 1 (packet-qos (op-packet op))))
          (progn
           (forget-op client op)
           (finish-op client op
                     :result (packet-reason-code p)
                     :error (when (reason-code-error-p (packet-reason-code p))
                              (make-condition 'operation-failed
                                              :operation :publish
                                              :reason-code (packet-reason-code p)
                                              :properties (packet-properties p)))))
          (log-event :debug "PUBACK for unknown packet id ~d" (packet-id p)))
      (pump-queue client))))

(defmethod handle-packet ((client client) (p pubrec-packet) gen)
  (declare (ignore gen))
  (let ((lsn nil) (transport nil))
    (with-client-lock (client)
      (let ((op (gethash (packet-id p) (client-ops client)))
            (rc (packet-reason-code p)))
        (cond
          ((and op (eq (op-kind op) :publish) (member (op-state op) '(:sent :pubrel))
                (= 2 (packet-qos (op-packet op))))
           (if (reason-code-error-p rc)
               (progn
                 (forget-op client op)
                 (finish-op client op :error (make-condition 'operation-failed
                                                             :operation :publish
                                                             :reason-code rc
                                                             :properties (packet-properties p)))
                 (pump-queue client)
                 (return-from handle-packet))
               (progn
                 (setf (op-state op) :pubrel
                       (op-result op) rc
                       lsn (store-op-pubrel client op)
                       transport (client-transport client))
                 (unless lsn
                   (%send client (make-instance 'pubrel-packet :id (packet-id p)))
                   (return-from handle-packet)))))
          (t
           (%send client (make-instance 'pubrel-packet :id (packet-id p) :reason-code #x92))
           (return-from handle-packet)))))
    ;; With a session store, PUBREL waits until its state is durable: once the
    ;; server has it, the message must never be resent as a PUBLISH.
    (wait-durable client lsn)
    (%send client (make-instance 'pubrel-packet :id (packet-id p)) :transport transport)))

(defmethod handle-packet ((client client) (p pubcomp-packet) gen)
  (declare (ignore gen))
  (with-client-lock (client)
    (let ((op (gethash (packet-id p) (client-ops client))))
      (when (and op (eq (op-kind op) :publish) (eq (op-state op) :pubrel))
        (forget-op client op)
        (finish-op client op
                   :result (op-result op)
                   :error (when (reason-code-error-p (packet-reason-code p))
                            (make-condition 'operation-failed
                                            :operation :publish
                                            :reason-code (packet-reason-code p)
                                            :properties (packet-properties p)))))
      (pump-queue client))))

(defmethod handle-packet ((client client) (p pubrel-packet) gen)
  (declare (ignore gen))
  (with-client-lock (client)
    (let ((id (packet-id p)))
      (if (gethash id (client-inbound-qos2 client))
          (progn
            (remhash id (client-inbound-qos2 client))
            (store-inbound-qos2-delete client id)
            (decf (client-inbound-unacked client))
            (%send client (make-instance 'pubcomp-packet :id id)))
          (%send client (make-instance 'pubcomp-packet :id id :reason-code #x92))))))

(defun finish-ack-op (client p kind)
  (with-client-lock (client)
    (let ((op (gethash (packet-id p) (client-ops client))))
      (when (and op (eq (op-kind op) kind))
        (finish-op client op :result (list (packet-reason-codes p) (packet-properties p)))))))

(defmethod handle-packet ((client client) (p suback-packet) gen)
  (declare (ignore gen))
  (finish-ack-op client p :subscribe))

(defmethod handle-packet ((client client) (p unsuback-packet) gen)
  (declare (ignore gen))
  (finish-ack-op client p :unsubscribe))

(defmethod handle-packet ((client client) (p auth-packet) gen)
  (declare (ignore gen))
  (case (packet-reason-code p)
    (#x18 (answer-auth-challenge client (client-transport client) p))
    (#x00 (with-client-lock (client)
            (let ((op (client-reauth-op client)))
              (unless op (protocol-violation "unexpected AUTH success"))
              (setf (client-reauth-op client) nil)
              (finish-op client op :result (packet-properties p)))))
    (t (protocol-violation "AUTH with reason 0x~2,'0x" (packet-reason-code p)))))

(defun correlation-key (octets)
  (map 'string #'code-char octets))

(defmethod handle-packet ((client client) (p publish-packet) gen)
  (let* ((props (packet-properties p))
         (alias (getf props :topic-alias))
         (topic (packet-topic p))
         (qos (packet-qos p))
         (id (packet-id p)))
    (with-client-lock (client)
      (when alias
        (when (> alias (client-topic-alias-maximum client))
          (violation #x94 "topic alias ~d exceeds our maximum ~d"
                     alias (client-topic-alias-maximum client)))
        (if (plusp (length topic))
            (setf (gethash alias (client-inbound-aliases client)) topic)
            (setf topic (or (gethash alias (client-inbound-aliases client))
                            (protocol-violation "unknown topic alias ~d" alias)))))
      (unless (valid-topic-name-p topic)
        (violation #x90 "invalid topic name ~s" topic))
      (let ((message (message-from-publish p))
            (ack nil))
        (setf (message-topic message) topic)
        (case qos
          (1 (setf ack :puback))
          (2 (when (gethash id (client-inbound-qos2 client))
               ;; Duplicate of a message we already accepted.
               (%send client (make-instance 'pubrec-packet :id id))
               (return-from handle-packet))
             (setf (gethash id (client-inbound-qos2 client)) t
                   ack :pubrec)
             (store-inbound-qos2 client id)))
        (when ack
          (when (>= (client-inbound-unacked client) (client-receive-maximum client))
            (violation #x93 "server exceeded our receive maximum"))
          (incf (client-inbound-unacked client)))
        ;; Responses to REQUEST are consumed here rather than delivered.
        (let* ((corr (getf props :correlation-data))
               (op (and corr (gethash (correlation-key corr) (client-requests client)))))
          (when op
            (remhash (correlation-key corr) (client-requests client))
            (finish-op client op :result message)
            (setf message nil)))
        (mailbox-put (client-delivery-mailbox client) (list message ack id gen))))))

(defun send-ack (client gen kind id)
  (when (eq kind :pubrec)
    ;; The packet identifier must be durable first, so that the server's
    ;; resend after a restart is recognised as a duplicate.
    (wait-all-durable client))
  (with-client-lock (client)
    (when (and (= gen (client-generation client)) (connectedp client))
      (handler-case
          (ecase kind
            (:puback
             (decf (client-inbound-unacked client))
             (%send client (make-instance 'puback-packet :id id)))
            (:pubrec
             (%send client (make-instance 'pubrec-packet :id id))))
        (mqtt-error () nil)))))

(defun delivery-loop (client)
  (loop
    (let ((item (mailbox-get (client-delivery-mailbox client))))
      (when (eq item :stop) (return))
      (destructuring-bind (message ack id gen) item
        (let ((handlers (and message (matching-handlers client (message-topic message)))))
          (cond
            (handlers
             (dolist (fn handlers)
               (handler-case (funcall fn client message)
                 (error (e) (log-event :error "subscription handler: ~a" e))))
             (when ack (send-ack client gen ack id)))
            ((client-on-message client)
             (when message
               (handler-case (funcall (client-on-message client) client message)
                 (error (e) (log-event :error "on-message handler: ~a" e))))
             (when ack
               (send-ack client gen ack id)))
            (t (queue-for-receive client item))))))))

(defun matching-handlers (client topic)
  "The SUBSCRIBE handlers whose filters match TOPIC."
  (with-client-lock (client)
    (loop for (filter . fn) being the hash-values of (client-handlers client)
          when (topic-matches-p filter topic) collect fn)))

(defun queue-for-receive (client item)
  "Queue ITEM for RECEIVE-MESSAGE, which acknowledges it. An item with no
message (a response consumed by REQUEST) is acknowledged here, unless earlier
items still owe their acknowledgements, which must go first (4.6)."
  (destructuring-bind (message ack id gen) item
    (bt:with-lock-held ((client-ack-lock client))
      (cond
        ((and (null message) (zerop (client-queued-unacked client)))
         (when ack (send-ack client gen ack id)))
        ((and message (null ack)
              (>= (mailbox-count (client-user-queue client))
                  (client-max-queued-messages client)))
         (log-event :warn "client ~a: receive queue full; dropping QoS 0 message on ~s"
                    (client-client-id client) (message-topic message)))
        ((or message ack)
         (when ack (incf (client-queued-unacked client)))
         (mailbox-put (client-user-queue client) item))))))

;;; ------------------------------------------------------------------
;;; Public operations

(defun check-publish-properties (properties)
  "Return PROPERTIES after checking each may be sent in a PUBLISH. A bad one
signals INVALID-PUBLISH-PROPERTY with the restart DROP-PROPERTY, which leaves
it out."
  (flet ((bad (name control &rest args)
           (error 'invalid-publish-property :name name
                                            :message (apply #'format nil control args))))
    (loop for (k v) on properties by #'cddr
          when (restart-case
                   (progn
                     (unless (property-allowed-p k :publish)
                       (bad k "property ~s is not valid in PUBLISH" k))
                     ;; A received message's properties may carry these
                     ;; (3.3.4), so republishing one trips this check.
                     (when (member k '(:topic-alias :subscription-identifiers))
                       (bad k "property ~s is managed by the protocol" k))
                     (when (and (eq k :response-topic) (not (valid-topic-name-p v)))
                       (bad k "response topic must be a valid topic name"))
                     t)
                 (drop-property ()
                   :report (lambda (s) (format s "Publish without the ~s property." k))
                   nil))
            append (list k v))))

(defun publish (client topic payload &key (qos 0) retain properties (wait t) timeout)
  "Publish PAYLOAD (octets, a string, or NIL) to TOPIC.

QoS 0 returns NIL once the packet is written. For QoS 1 and 2, with WAIT
true (the default) this returns the server's reason code when the exchange
completes and signals OPERATION-FAILED on a failure reason code; with WAIT
NIL it returns an operation object immediately. PROPERTIES is a plist of
:PAYLOAD-FORMAT-INDICATOR :MESSAGE-EXPIRY-INTERVAL :CONTENT-TYPE
:RESPONSE-TOPIC :CORRELATION-DATA :USER-PROPERTIES.

While disconnected with AUTO-RECONNECT, QoS 1 and 2 messages are queued and
sent after reconnection."
  (check-qos qos)
  (unless (valid-topic-name-p topic)
    (error 'mqtt-error :message (format nil "invalid topic name ~s" topic)))
  (setf properties (check-publish-properties properties))
  (when (getf properties :correlation-data)
    (setf properties (list* :correlation-data (payload-octets (getf properties :correlation-data))
                            (plist-remove properties :correlation-data))))
  (loop
    ;; The server's limits from CONNACK (3.2.2.3.4, 3.2.2.3.5). Signalled
    ;; outside the client lock so a handler or the debugger does not stall
    ;; the client.
    (multiple-value-bind (known maximum-qos retain-available)
        (with-client-lock (client)
          (values (client-ever-connected client)
                  (client-server-maximum-qos client)
                  (client-server-retain-available client)))
      (when (and known (> qos maximum-qos))
        (restart-case
            (error 'operation-failed :operation :publish :reason-code #x9B
                                     :properties (list :reason-string
                                                       (format nil "server maximum QoS is ~d"
                                                               maximum-qos)))
          (downgrade-qos ()
            :report (lambda (s) (format s "Publish at QoS ~d, the server's maximum." maximum-qos))
            (setf qos maximum-qos))))
      (when (and retain known (not retain-available))
        (restart-case (error 'operation-failed :operation :publish :reason-code #x9A)
          (publish-without-retain ()
            :report "Publish without the retain flag."
            (setf retain nil)))))
    ;; Send or queue under the lock, checking the limits again there: a
    ;; reconnect since the check above may have brought new ones, and then we
    ;; go round again.
    (let ((packet (make-instance 'publish-packet :topic topic :qos qos :retain (and retain t)
                                                 :payload (payload-octets payload)
                                                 :properties properties)))
      (if (zerop qos)
          (when (with-client-lock (client)
                  (when (publish-within-limits-p client qos retain)
                    (cond ((connectedp client) (%send-publish client packet))
                          ((reconnecting-p client) (queue-qos0-publish client packet))
                          (t (error 'not-connected)))
                    t))
            (return nil))
          (let* ((lsn nil)
                 (op (with-client-lock (client)
                      (when (publish-within-limits-p client qos retain)
                        (unless (or (connectedp client) (reconnecting-p client))
                          (error 'not-connected))
                        (setf (packet-id packet) (allocate-packet-id client))
                        (let ((limit (client-server-maximum-packet-size client)))
                          (when limit
                            (let ((size (length (encode-packet packet))))
                              (when (> size limit)
                                (error 'packet-too-large :size size :limit limit)))))
                        (let ((op (register-op client (make-op :publish
                                                               :packet-id (packet-id packet)
                                                               :packet packet))))
                          (if (client-store-open client)
                              ;; Sent once its record is durable, below.
                              (progn (setf (op-state op) :storing)
                                     (setf lsn (store-publish-op client op)))
                              (progn (fifo-push (client-queue client) op)
                                     (pump-queue client)))
                          op)))))
            (when lsn
              (wait-durable client lsn)
              (with-client-lock (client)
                (when (and (not (op-done op)) (eq (op-state op) :storing))
                  (setf (op-state op) :queued)
                  (fifo-push (client-queue client) op)
                  (pump-queue client))))
            (when op
              (return (if wait (wait-op client op timeout) op))))))))

(defun reconnecting-p (client)
  "True while AUTO-RECONNECT is working to restore a lost connection. Client
lock held."
  (and (not (connectedp client))
       (client-auto-reconnect client)
       (client-ever-connected client)
       (not (client-stopping client))))

(defun queue-qos0-publish (client packet)
  "Hold a QoS 0 PUBLISH until the client reconnects. Client lock held."
  (if (>= (fifo-count (client-qos0-queue client)) (client-max-queued-messages client))
      (log-event :warn "client ~a: reconnect queue full; dropping QoS 0 message on ~s"
                 (client-client-id client) (packet-topic packet))
      (fifo-push (client-qos0-queue client) packet)))

(defun send-queued-qos0 (client)
  "Send the QoS 0 publishes made while reconnecting. Client lock held."
  (handler-case
      (loop until (fifo-empty-p (client-qos0-queue client))
            do (%send-publish client (fifo-pop (client-qos0-queue client))))
    (mqtt-error () nil)))

(defun await-connection (client timeout kind)
  "Return once CLIENT is connected, waiting up to TIMEOUT seconds while it
reconnects. Signals NOT-CONNECTED if it is not reconnecting, and MQTT-TIMEOUT
(with CONTINUE-WAITING) if TIMEOUT passes."
  (let ((timeout (or timeout (client-operation-timeout client))))
    (loop
      (let* ((deadline (and timeout (+ (now) timeout)))
             (status (with-client-lock (client)
                       (loop
                         (cond ((connectedp client) (return :connected))
                               ((not (reconnecting-p client)) (return :not-connected))
                               ((and deadline (>= (now) deadline)) (return :timeout)))
                         (bt:condition-wait (client-cv client) (client-lock client)
                                            :timeout (if deadline
                                                         (max 0.01 (min 1 (- deadline (now))))
                                                         1))))))
        (ecase status
          (:connected (return))
          (:not-connected (error 'not-connected))
          (:timeout
           (restart-case (error 'mqtt-timeout :operation kind)
             (continue-waiting (&optional seconds)
               :report (lambda (s) (format s "Keep waiting for the client to reconnect."))
               (when seconds (setf timeout seconds))))))))))

(defun publish-within-limits-p (client qos retain)
  "True if the server's CONNACK limits allow a publish at QOS with RETAIN.
Client lock held."
  (or (not (client-ever-connected client))
      (and (<= qos (client-server-maximum-qos client))
           (or (not retain) (client-server-retain-available client)))))

(defun normalize-subscriptions (spec default-qos)
  (flet ((one (x)
           (etypecase x
             (subscription x)
             (string (make-subscription x :qos default-qos))
             (cons (destructuring-bind (filter &key (qos default-qos) no-local
                                                 retain-as-published (retain-handling 0))
                       x
                     (make-subscription filter :qos qos :no-local no-local
                                               :retain-as-published retain-as-published
                                               :retain-handling retain-handling))))))
    (if (or (stringp spec) (subscription-p spec)
            (and (consp spec) (stringp (car spec))
                 (or (null (cdr spec)) (keywordp (cadr spec)))))
        (list (one spec))
        (mapcar #'one spec))))

(defun check-filter (filter)
  (let ((shared (parse-shared-subscription filter)))
    (when (or (eq shared :invalid)
              (and (null shared) (not (valid-topic-filter-p filter))))
      (error 'mqtt-error :message (format nil "invalid topic filter ~s" filter)))))

(defun send-and-wait (client op packet timeout)
  (await-connection client timeout (op-kind op))
  (with-client-lock (client)
    (unless (connectedp client) (error 'not-connected))
    (setf (packet-id packet) (allocate-packet-id client)
          (op-packet-id op) (packet-id packet)
          (op-packet op) packet)
    (register-op client op)
    (handler-case (%send client packet)
      (error (e)
        (finish-op client op)
        (error e))))
  (wait-op client op timeout))

(defun subscribe (client subscriptions &key (qos 0) subscription-identifier user-properties
                                            timeout handler)
  "Subscribe to one or more topic filters. SUBSCRIPTIONS is a filter string, a
list (filter &key qos no-local retain-as-published retain-handling), a
SUBSCRIPTION, or a list of these. QOS is the default for bare strings.
Returns the list of reason codes (granted QoS, or a failure code) and the
SUBACK properties.

HANDLER, a function of (client message), receives the messages whose topics
these filters match, instead of ON-MESSAGE or RECEIVE-MESSAGE. It runs on the
delivery thread like ON-MESSAGE, and a message matching several handlers'
filters goes to each. It replaces any handler the filters had, stays across
reconnections, and is removed by UNSUBSCRIBE. Without HANDLER, a filter keeps
the handler it has."
  (let ((subs (normalize-subscriptions subscriptions qos))
        (done nil))
    (dolist (s subs) (check-filter (subscription-filter s)))
    (let ((previous '()))
      (when handler
        ;; Before the SUBSCRIBE goes out: retained messages follow the SUBACK
        ;; at once.
        (with-client-lock (client)
          (dolist (s subs)
            (let ((filter (subscription-filter s)))
              (push (cons filter (gethash filter (client-handlers client))) previous)
              (setf (gethash filter (client-handlers client))
                    (cons (handler-match-filter filter) handler))))))
      (flet ((restore (filter)
               (let ((old (cdr (assoc filter previous :test #'equal))))
                 (if old
                     (setf (gethash filter (client-handlers client)) old)
                     (remhash filter (client-handlers client))))))
        (unwind-protect
             (let* ((props (append (when subscription-identifier
                                     (list :subscription-identifiers
                                           (list subscription-identifier)))
                                   (when user-properties
                                     (list :user-properties user-properties))))
                    (result (send-and-wait client (make-op :subscribe)
                                           (make-instance 'subscribe-packet
                                                          :subscriptions subs
                                                          :properties props)
                                           timeout))
                    (codes (first result)))
               (with-client-lock (client)
                 (loop for s in subs
                       for rc in codes
                       do (if (reason-code-error-p rc)
                              (when handler (restore (subscription-filter s)))
                              (setf (gethash (subscription-filter s)
                                             (client-subscriptions client))
                                    (cons s subscription-identifier)))))
               (setf done t)
               (values codes (second result)))
          (unless (or done (null handler))
            (with-client-lock (client)
              (dolist (s subs) (restore (subscription-filter s))))))))))

(defun handler-match-filter (filter)
  "The filter a handler for FILTER matches topics against: without the
$share/NAME/ prefix of a shared subscription."
  (multiple-value-bind (share-name real) (parse-shared-subscription filter)
    (if (and share-name (not (eq share-name :invalid))) real filter)))

(defun unsubscribe (client filters &key user-properties timeout)
  "Unsubscribe from FILTERS (a string or list of strings). Returns the list of
reason codes and the UNSUBACK properties."
  (let* ((filters (if (stringp filters) (list filters) filters))
         (result (send-and-wait client (make-op :unsubscribe)
                                (make-instance 'unsubscribe-packet
                                               :filters filters
                                               :properties (when user-properties
                                                             (list :user-properties
                                                                   user-properties)))
                                timeout)))
    (with-client-lock (client)
      (dolist (f filters)
        (remhash f (client-subscriptions client))
        (remhash f (client-handlers client))))
    (values (first result) (second result))))

(defun resubscribe-all (client)
  "Re-send stored subscriptions without waiting. Call with the lock held."
  (maphash (lambda (filter entry)
             (declare (ignore filter))
             (destructuring-bind (sub . sub-id) entry
               (let* ((packet (make-instance 'subscribe-packet
                                             :subscriptions (list sub)
                                             :properties (when sub-id
                                                           (list :subscription-identifiers
                                                                 (list sub-id)))))
                      (op (make-op :subscribe)))
                 (setf (packet-id packet) (allocate-packet-id client)
                       (op-packet-id op) (packet-id packet)
                       (op-packet op) packet)
                 (register-op client op)
                 (handler-case (%send client packet)
                   (mqtt-error () (return-from resubscribe-all))))))
           (client-subscriptions client)))

(defun receive-message (client &key timeout)
  "Return the next message received while no ON-MESSAGE handler is set, or NIL
after TIMEOUT seconds (NIL waits forever). A QoS 1 or 2 message is
acknowledged to the server as it is returned."
  (let ((deadline (and timeout (+ (now) timeout))))
    (loop
      (multiple-value-bind (item found)
          (mailbox-get (client-user-queue client)
                       :timeout (and deadline (max 0 (- deadline (now)))))
        (unless found (return nil))
        (destructuring-bind (message ack id gen) item
          (when ack
            (bt:with-lock-held ((client-ack-lock client))
              (send-ack client gen ack id)
              (decf (client-queued-unacked client))))
          (when message (return message)))))))

(defun reauthenticate (client &key data timeout)
  "Start enhanced re-authentication (4.12.1) with the connection's
authentication method. Returns the properties of the server's final AUTH.

If an earlier call gave up waiting (it timed out) and the server has not
finished that exchange yet, this waits for that exchange instead of starting a
second one, and DATA is not sent."
  (let ((method (client-authentication-method client))
        (op nil))
    (unless method
      (error 'mqtt-error :message "client has no authentication method"))
    (with-client-lock (client)
      (unless (connectedp client) (error 'not-connected))
      (let ((pending (client-reauth-op client)))
        (cond ((null pending)
               (setf op (make-op :reauth)
                     (client-reauth-op client) op)
               (%send client (make-instance 'auth-packet
                                            :reason-code #x19
                                            :properties (list* :authentication-method method
                                                               (when data
                                                                 (list :authentication-data
                                                                       (payload-octets data)))))))
              ;; Still outstanding at the server: sending another AUTH 0x19
              ;; mid-exchange would confuse it, and a late answer must still
              ;; find this operation.
              ((eq (op-state pending) :abandoned)
               (setf (op-state pending) :waiting
                     op pending))
              (t (error 'mqtt-error :message "re-authentication already in progress")))))
    (let ((done nil))
      (unwind-protect
           (multiple-value-prog1 (wait-op client op timeout)
             (setf done t))
        (unless done
          (with-client-lock (client)
            (unless (op-done op)
              (setf (op-state op) :abandoned))))))))

(defun request (client topic payload &key response-topic (qos 1) properties timeout)
  "Publish a request and wait for the response (4.10). The response is the
first message carrying this request's correlation data. RESPONSE-TOPIC
defaults to one derived from the server's response information (if the client
asked for it) or from the client identifier; the client subscribes to it
automatically. Returns the response MESSAGE."
  (let* ((response-topic
           (or response-topic
               (let ((info (client-server-property client :response-information)))
                 (format nil "~a/~a/responses"
                         (if (and info (plusp (length info))) (string-right-trim "/" info) "mqtt5")
                         (client-client-id client)))))
         (correlation (random-octets 16))
         (key (correlation-key correlation))
         (op (make-op :request)))
    (unless (with-client-lock (client) (gethash response-topic (client-response-topics client)))
      (let ((rc (first (subscribe client response-topic :qos (max qos 1)))))
        (when (reason-code-error-p rc)
          (error 'operation-failed :operation :subscribe :reason-code rc)))
      (with-client-lock (client)
        (setf (gethash response-topic (client-response-topics client)) t)))
    (with-client-lock (client)
      (register-op client op)
      (setf (gethash key (client-requests client)) op))
    ;; Forget the request only if we leave without a response: a handler may
    ;; choose CONTINUE-WAITING on a timeout, and the response must still match.
    (let ((ok nil))
      (unwind-protect
           (multiple-value-prog1
               (progn
                 (publish client topic payload
                          :qos qos
                          :properties (list* :response-topic response-topic
                                             :correlation-data correlation
                                             properties)
                          :timeout timeout)
                 (wait-op client op timeout))
             (setf ok t))
        (unless ok
          (with-client-lock (client)
            (remhash key (client-requests client))))))))

(defparameter +close-wait+ 2
  "Seconds DISCONNECT waits for the server to answer a WebSocket Close frame.")

(defun disconnect (client &key (reason-code 0) session-expiry-interval user-properties
                               reason-string)
  "Close the connection with a DISCONNECT packet and stop the client's threads.
Use REASON-CODE #x04 to have the server publish the will message.
SESSION-EXPIRY-INTERVAL changes how long the server keeps the session."
  (let ((transport nil) (threads '()) (closing nil))
    (with-client-lock (client)
      (setf (client-stopping client) t)
      (setf transport (client-transport client))
      (when (and transport (connectedp client))
        (ignore-errors
         (%send client (make-instance
                        'disconnect-packet
                        :reason-code reason-code
                        :properties (append
                                     (when session-expiry-interval
                                       (list :session-expiry-interval session-expiry-interval))
                                     (when reason-string
                                       (list :reason-string reason-string))
                                     (when user-properties
                                       (list :user-properties user-properties)))))))
      (when transport
        ;; Over WebSocket, a Close frame first; the server answers it and the
        ;; reader ends on its own (RFC 6455 7.1.1).
        (setf closing (and (connectedp client) (transport-begin-close transport)))
        (unless closing (transport-shutdown transport)))
      (setf threads (list (client-reader-thread client)
                          (client-keepalive-thread client)
                          (client-reconnect-thread client)))
      (notify client))
    (when closing
      (let ((reader (first threads))
            (deadline (+ (now) +close-wait+)))
        (loop while (and reader (not (eq reader (bt:current-thread)))
                         (bt:thread-alive-p reader) (< (now) deadline))
              do (sleep 0.01)))
      (transport-shutdown transport))
    (mapc #'join-quietly threads)
    (let ((delivery (client-delivery-thread client)))
      (when delivery
        (mailbox-put (client-delivery-mailbox client) :stop)
        (join-quietly delivery)
        (setf (client-delivery-thread client) nil)))
    (with-client-lock (client)
      (setf (client-state client) :disconnected
            (client-reader-thread client) nil
            (client-keepalive-thread client) nil
            (client-reconnect-thread client) nil)
      (close-session-store client))
    client))

(defmacro with-client ((var &rest args) &body body)
  "Create and connect a client, run BODY, and disconnect."
  (multiple-value-bind (decls forms) (split-declarations body)
    `(let ((,var (make-client ,@args)))
       ,@decls
       (connect ,var)
       (unwind-protect (progn ,@forms)
         (disconnect ,var)))))
