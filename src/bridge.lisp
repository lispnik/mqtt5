;;;; bridge.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Bridges: a broker connects to a remote broker as an MQTT v5 client and
;;;; forwards messages in either or both directions, following mosquitto's
;;;; "topic pattern direction qos local-prefix remote-prefix" rules.
;;;;
;;;; Each running bridge has a CLIENT (src/client.lisp) with AUTO-RECONNECT
;;;; and a session store, plus two threads of its own:
;;;;
;;;; - the supervisor makes the first connection, and connects again if the
;;;;   client gives up reconnecting (a refusal such as bad credentials);
;;;; - the forwarder takes local messages from the bridge's outbox and
;;;;   publishes them to the remote broker.
;;;;
;;;; Local messages reach the outbox through in-process subscriptions (the
;;;; machinery of BROKER-SUBSCRIBE), so a slow or disconnected remote broker
;;;; never holds up the broker's local delivery thread. Remote messages arrive
;;;; on the client's delivery thread and are published locally there, before
;;;; the client acknowledges them.
;;;;
;;;; Loops: remote subscriptions use No Local (3.8.3.1), so what the bridge
;;;; publishes to the remote broker is not sent back to it; and a message the
;;;; bridge publishes locally carries the bridge's origin, which the bridge's
;;;; own local subscriptions skip, so it is not sent back out either.
;;;;
;;;; Lock order: broker lock, then client lock, then the bridge lock, which is
;;;; a leaf (only counters and wake-ups are under it).

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; Topic rules

(defstruct (bridge-rule (:constructor %make-bridge-rule))
  pattern direction qos local-prefix remote-prefix local-filter remote-filter)

(defun rule-out-p (rule) (member (bridge-rule-direction rule) '(:out :both)))
(defun rule-in-p (rule) (member (bridge-rule-direction rule) '(:in :both)))

(defun parse-bridge-rule (spec)
  "A BRIDGE-RULE from SPEC: a pattern string, or (pattern &key direction qos
local-prefix remote-prefix)."
  (destructuring-bind (pattern &key (direction :out) (qos 0) (local-prefix "")
                                    (remote-prefix ""))
      (if (stringp spec) (list spec) spec)
    (flet ((bad (control &rest args)
             (error 'mqtt-error :message (format nil "bridge topic ~s: ~?" spec control args))))
      (unless (stringp pattern) (bad "the pattern must be a string"))
      (unless (member direction '(:in :out :both)) (bad "direction must be :in, :out or :both"))
      (unless (member qos '(0 1 2)) (bad "QoS must be 0, 1 or 2"))
      (dolist (prefix (list local-prefix remote-prefix))
        (unless (and (stringp prefix) (not (find #\+ prefix)) (not (find #\# prefix)))
          (bad "prefixes must be strings without wildcards")))
      ;; No Local is a protocol error on a shared subscription (MQTT-3.8.3-4).
      (when (parse-shared-subscription pattern) (bad "shared subscriptions cannot be bridged"))
      (let ((local (concatenate 'string local-prefix pattern))
            (remote (concatenate 'string remote-prefix pattern)))
        (dolist (filter (list local remote))
          (unless (valid-topic-filter-p filter)
            (bad "~s is not a valid topic filter" filter)))
        (%make-bridge-rule :pattern pattern :direction direction :qos qos
                           :local-prefix local-prefix :remote-prefix remote-prefix
                           :local-filter local :remote-filter remote)))))

(defun swap-prefix (topic from to)
  "TOPIC with the prefix FROM replaced by TO, or NIL if that does not give a
valid topic name. A filter \"a/#\" also matches \"a\" (4.7.1.2), so a topic
equal to FROM without its trailing / maps to TO without its trailing /."
  (let ((result
          (cond ((and (<= (length from) (length topic))
                      (string= from topic :end2 (length from)))
                 (concatenate 'string to (subseq topic (length from))))
                ((and (plusp (length from))
                      (char= (char from (1- (length from))) #\/)
                      (string= topic from :end2 (1- (length from))))
                 (string-right-trim "/" to)))))
    (and result (valid-topic-name-p result) result)))

(defun bridged-properties (properties)
  "The PUBLISH properties a bridge passes on. Topic aliases and subscription
identifiers belong to one connection and are dropped (3.3.2.3.4, 3.3.4)."
  (loop for (k v) on properties by #'cddr
        when (member k '(:payload-format-indicator :message-expiry-interval :content-type
                         :response-topic :correlation-data :user-properties))
          append (list k v)))

;;; ------------------------------------------------------------------
;;; Bridges

(defclass bridge ()
  ((name :initarg :name :reader bridge-name)
   (rules :initarg :rules :reader bridge-rules)
   (client-args :initarg :client-args :reader bridge-client-args)
   (session-store :initarg :session-store :reader bridge-session-store)
   (max-queued-messages :initarg :max-queued-messages :reader bridge-max-queued-messages)
   (reconnect-delay :initarg :reconnect-delay :reader bridge-reconnect-delay)
   (max-reconnect-delay :initarg :max-reconnect-delay :reader bridge-max-reconnect-delay)
   (connect-timeout :initarg :connect-timeout :reader bridge-connect-timeout)
   ;; Runtime state
   (lock :initform (bt:make-lock "mqtt5 bridge") :reader bridge-lock)
   (cv :initform (bt:make-condition-variable) :reader bridge-cv)
   (broker :initform nil :accessor bridge-broker)
   (client :initform nil :accessor bridge-client)
   (running :initform nil :accessor bridge-running)
   (outbox :initform (make-mailbox) :accessor bridge-outbox)
   (local-subscriptions :initform '() :accessor bridge-local-subscriptions)
   (subscribed :initform nil :accessor bridge-subscribed)
   (supervisor :initform nil :accessor bridge-supervisor)
   (forwarder :initform nil :accessor bridge-forwarder)
   ;; Status
   (connects :initform 0 :accessor bridge-connects)
   (connected-at :initform nil :accessor bridge-connected-at)
   (last-error :initform nil :accessor bridge-last-error)
   (messages-in :initform 0 :accessor bridge-messages-in)
   (messages-out :initform 0 :accessor bridge-messages-out)
   (messages-dropped :initform 0 :accessor bridge-messages-dropped)))

(defmethod print-object ((b bridge) stream)
  (print-unreadable-object (b stream :type t :identity t)
    (format stream "~s ~(~a~)" (bridge-name b) (bridge-state b))))

(defun bridge-origin (bridge)
  "The origin of messages BRIDGE publishes locally. Kept with retained
messages in the store, so it must be a string."
  (format nil "$bridge/~a" (bridge-name bridge)))

(defmacro with-bridge-lock ((bridge) &body body)
  `(bt:with-lock-held ((bridge-lock ,bridge)) ,@body))

(defun make-bridge (name &key host port url tls websocket websocket-headers client-id
                              username password (keep-alive 60) (clean-start nil)
                              (session-expiry-interval 3600) session-store topics
                              (reconnect-delay 1) (max-reconnect-delay 30)
                              (connect-timeout 10) (max-queued-messages 10000)
                              client-options)
  "Create a bridge to a remote broker, for MAKE-BROKER's :BRIDGES or
BROKER-ADD-BRIDGE. NAME is a string, unique among the broker's bridges.

HOST, PORT, URL, TLS, WEBSOCKET, WEBSOCKET-HEADERS, USERNAME, PASSWORD,
KEEP-ALIVE, CLEAN-START, SESSION-EXPIRY-INTERVAL, CONNECT-TIMEOUT,
RECONNECT-DELAY, MAX-RECONNECT-DELAY
            As for MAKE-CLIENT. The bridge resumes its session at the remote
            broker by default (CLEAN-START NIL, SESSION-EXPIRY-INTERVAL 3600).
CLIENT-ID   Defaults to \"<host name>.<NAME>\".
SESSION-STORE  Where the bridge's client keeps QoS 1/2 messages until the
            remote broker acknowledges them (see MAKE-CLIENT). Defaults to a
            memory store, which survives remote outages; a file store also
            survives a restart of this process.
TOPICS      A list of rules, each a pattern string or
              (pattern &key (direction :out) (qos 0) local-prefix remote-prefix)
            DIRECTION is :OUT (local to remote), :IN (remote to local) or
            :BOTH. Locally the rule covers LOCAL-PREFIX + pattern, remotely
            REMOTE-PREFIX + pattern, and a forwarded message's topic has the
            one prefix replaced by the other. Messages are forwarded at the
            lower of the rule's QoS and their own. A message matching several
            rules is forwarded once, by the first.
MAX-QUEUED-MESSAGES  Local messages waiting to be handed to the client, for
            example while the first connection is being made; newer ones are
            dropped beyond it.
CLIENT-OPTIONS  Further MAKE-CLIENT arguments, such as :USER-PROPERTIES or
            :RECEIVE-MAXIMUM."
  (unless (and (stringp name) (plusp (length name)))
    (error 'mqtt-error :message (format nil "bridge name must be a non-empty string: ~s" name)))
  (let ((rules (mapcar #'parse-bridge-rule topics))
        (args (append
               (loop for (k v) in `((:host ,host) (:port ,port) (:url ,url) (:tls ,tls)
                                    (:websocket ,websocket)
                                    (:websocket-headers ,websocket-headers)
                                    (:username ,username) (:password ,password))
                     when v append (list k v))
               (list :client-id (or client-id
                                    (format nil "~a.~a" (or (machine-instance) "mqtt5") name))
                     :keep-alive keep-alive
                     :clean-start clean-start
                     :session-expiry-interval session-expiry-interval
                     :connect-timeout connect-timeout
                     :reconnect-delay reconnect-delay
                     :max-reconnect-delay max-reconnect-delay)
               client-options)))
    (unless (or host url)
      (error 'mqtt-error :message (format nil "bridge ~s needs a :host or :url" name)))
    (let ((bridge (make-instance 'bridge :name name :rules rules :client-args args
                                         :session-store (or session-store (make-memory-store))
                                         :max-queued-messages max-queued-messages
                                         :reconnect-delay reconnect-delay
                                         :max-reconnect-delay max-reconnect-delay
                                         :connect-timeout connect-timeout)))
      ;; Built now so that bad client arguments are reported here, and so
      ;; that BRIDGE-STATUS can show the address before the bridge starts.
      (setf (bridge-client bridge) (make-bridge-client bridge))
      bridge)))

(defun ensure-bridge (thing)
  "A bridge from THING: a bridge, or a list of MAKE-BRIDGE arguments."
  (if (typep thing 'bridge) thing (apply #'make-bridge thing)))

(defun check-bridge-names (bridges)
  (loop for (b . rest) on bridges
        when (find (bridge-name b) rest :key #'bridge-name :test #'string=)
          do (error 'mqtt-error :message (format nil "two bridges are named ~s"
                                                 (bridge-name b)))))

(defun make-bridge-client (bridge)
  (apply #'make-client
         :auto-reconnect t
         ;; The bridge subscribes itself, on every connection without a
         ;; session (see BRIDGE-ON-CONNECT).
         :resubscribe nil
         :session-store (bridge-session-store bridge)
         :on-message (lambda (client message)
                       (declare (ignore client))
                       (bridge-inbound bridge message))
         :on-connect (lambda (client session-present)
                       (bridge-on-connect bridge client session-present))
         :on-disconnect (lambda (client reason)
                          (declare (ignore client))
                          (bridge-on-disconnect bridge reason))
         (bridge-client-args bridge)))

(defun bridge-address (bridge)
  (let ((client (bridge-client bridge)))
    (format nil "~a:~d" (client-host client) (client-effective-port client))))

(defun bridge-stopping-p (bridge)
  (not (bridge-running bridge)))

(defun bridge-wait (bridge seconds)
  "Sleep up to SECONDS, waking early when the bridge stops."
  (with-bridge-lock (bridge)
    (when (bridge-running bridge)
      (bt:condition-wait (bridge-cv bridge) (bridge-lock bridge) :timeout seconds))))

(defun bridge-state (bridge)
  "One of :STOPPED, :CONNECTING (no connection yet), :CONNECTED and
:RECONNECTING."
  (let ((client (bridge-client bridge)))
    (cond ((or (not (bridge-running bridge)) (null client)) :stopped)
          (t (with-client-lock (client)
               (cond ((connectedp client) :connected)
                     ((reconnecting-p client) :reconnecting)
                     (t :connecting)))))))

(defun bridge-status (bridge)
  "A plist describing BRIDGE: :NAME, :STATE (see BRIDGE-STATE), :ADDRESS
(host:port), :CLIENT-ID, :CONNECTS (connections made), :CONNECTED-AT
(universal time of the latest, or NIL), :LAST-ERROR (why the latest connection
ended or failed, a string, or NIL), :MESSAGES-OUT, :MESSAGES-IN,
:MESSAGES-DROPPED and :QUEUED (local messages not yet handed to the client)."
  (let ((client (bridge-client bridge))
        (state (bridge-state bridge)))  ; takes the client lock
    (with-bridge-lock (bridge)
      (list :name (bridge-name bridge)
            :state state
            :address (bridge-address bridge)
            :client-id (client-client-id client)
            :connects (bridge-connects bridge)
            :connected-at (bridge-connected-at bridge)
            :last-error (bridge-last-error bridge)
            :messages-out (bridge-messages-out bridge)
            :messages-in (bridge-messages-in bridge)
            :messages-dropped (bridge-messages-dropped bridge)
            :queued (mailbox-count (bridge-outbox bridge))))))

(defun count-dropped (bridge control &rest args)
  "Count a dropped message, logging the first and every thousandth."
  (let ((n (with-bridge-lock (bridge) (incf (bridge-messages-dropped bridge)))))
    (when (or (= n 1) (zerop (mod n 1000)))
      (log-event :warn "bridge ~a: ~? (~d dropped so far)" (bridge-name bridge) control args n))))

;;; ------------------------------------------------------------------
;;; Connection

(defun remote-subscriptions (bridge)
  "One SUBSCRIPTION per remote filter of the :IN and :BOTH rules, at the
highest QoS of the rules sharing it. No Local keeps what the bridge publishes
from coming back to it (3.8.3.1); Retain As Published keeps the retain flag
of live messages, so retained state propagates."
  (let ((filters '()))
    (dolist (rule (bridge-rules bridge))
      (when (rule-in-p rule)
        (let ((entry (assoc (bridge-rule-remote-filter rule) filters :test #'string=)))
          (if entry
              (setf (cdr entry) (max (cdr entry) (bridge-rule-qos rule)))
              (push (cons (bridge-rule-remote-filter rule) (bridge-rule-qos rule)) filters)))))
    (loop for (filter . qos) in (nreverse filters)
          collect (make-subscription filter :qos qos :no-local t :retain-as-published t))))

(defun bridge-on-connect (bridge client session-present)
  "The client's ON-CONNECT: subscribe at the remote broker on the bridge's
first connection, and whenever the remote broker kept no session."
  (with-bridge-lock (bridge)
    (incf (bridge-connects bridge))
    (setf (bridge-connected-at bridge) (get-universal-time)))
  (log-event :info "bridge ~a connected to ~a as ~a (session present: ~a)"
             (bridge-name bridge) (bridge-address bridge) (client-client-id client)
             session-present)
  (let ((subs (remote-subscriptions bridge)))
    (unless subs
      (setf (bridge-subscribed bridge) t))
    (when (and subs (or (not session-present) (not (bridge-subscribed bridge))))
      (setf (bridge-subscribed bridge) nil)
      (handler-case
          (let ((codes (subscribe client subs)))
            (loop for s in subs
                  for rc in codes
                  when (reason-code-error-p rc)
                    do (log-event :warn "bridge ~a: remote broker refused ~s: 0x~2,'0x ~a"
                                  (bridge-name bridge) (subscription-filter s) rc
                                  (reason-code-description rc)))
            (setf (bridge-subscribed bridge) t))
        (error (e)
          (log-event :warn "bridge ~a: subscribing at the remote broker failed: ~a"
                     (bridge-name bridge) e))))))

(defun bridge-on-disconnect (bridge reason)
  (with-bridge-lock (bridge)
    (setf (bridge-last-error bridge) (and reason (princ-to-string reason))))
  (when (bridge-running bridge)
    (log-event :warn "bridge ~a disconnected from ~a: ~a"
               (bridge-name bridge) (bridge-address bridge) (or reason "connection closed"))))

(defun bridge-supervisor-loop (bridge)
  "Make the first connection, and connect again whenever the client is
neither connected nor reconnecting (it gives up on some refusals), backing
off exponentially."
  (let ((delay (bridge-reconnect-delay bridge))
        (client (bridge-client bridge)))
    (loop
      (when (bridge-stopping-p bridge) (return))
      (if (with-client-lock (client) (or (connectedp client) (reconnecting-p client)))
          (progn (setf delay (bridge-reconnect-delay bridge))
                 (bridge-wait bridge 1))
          (handler-case
              (progn (connect client)
                     (setf delay (bridge-reconnect-delay bridge)))
            (error (e)
              (with-bridge-lock (bridge)
                (setf (bridge-last-error bridge) (princ-to-string e)))
              (log-event :warn "bridge ~a: cannot connect to ~a: ~a"
                         (bridge-name bridge) (bridge-address bridge) e)
              (bridge-wait bridge (* delay (+ 0.5 (random 0.5))))
              (setf delay (min (bridge-max-reconnect-delay bridge) (* 2 delay)))))))))

;;; ------------------------------------------------------------------
;;; Remote to local

(defun first-rule (bridge topic test filter-key)
  (find-if (lambda (rule)
             (and (funcall test rule) (topic-matches-p (funcall filter-key rule) topic)))
           (bridge-rules bridge)))

(defun bridge-inbound (bridge message)
  "Publish a message from the remote broker locally, as BROKER-PUBLISH would,
with the bridge as its origin. Runs on the client's delivery thread, which
acknowledges the message when this returns; with a broker store, that is
after the message is durable."
  (let* ((broker (bridge-broker bridge))
         (topic (message-topic message))
         (rule (first-rule bridge topic #'rule-in-p #'bridge-rule-remote-filter))
         ;; A subscription left at the remote broker by an earlier
         ;; configuration matches no rule.
         (local (and rule (swap-prefix topic (bridge-rule-remote-prefix rule)
                                       (bridge-rule-local-prefix rule)))))
    (cond
      ((or (null broker) (null rule))
       (count-dropped bridge "no rule for ~s" topic))
      ((null local)
       (count-dropped bridge "~s maps to no valid local topic" topic))
      (t
       (let* ((qos (min (message-qos message) (bridge-rule-qos rule)
                        (broker-maximum-qos broker)))
              (props (bridged-properties (message-properties message)))
              (interval (getf props :message-expiry-interval))
              (stored (make-stored-message
                       (make-message :topic local :payload (message-payload message)
                                     :qos qos
                                     :retain (and (message-retain message)
                                                  (broker-retain-available broker))
                                     :properties props)
                       :expires-at (and interval (+ (now) interval))
                       :origin (bridge-origin bridge)))
              (store (broker-store broker))
              (lsn nil))
         (with-broker-lock (broker)
           (when (broker-running broker)
             (publish-stored broker stored)
             (setf lsn (and store (store-pending-lsn store)))))
         (when (and lsn (plusp qos))
           (store-wait store lsn))
         (with-bridge-lock (bridge)
           (incf (bridge-messages-in bridge))))))))

;;; ------------------------------------------------------------------
;;; Local to remote

(defun bridge-enqueue (bridge rule message expires-at)
  "Queue MESSAGE for the forwarder, unless the outbox is full. Called on the
broker's local delivery thread, or with the broker lock held."
  (if (>= (mailbox-count (bridge-outbox bridge)) (bridge-max-queued-messages bridge))
      (count-dropped bridge "queue full; dropping message on ~s" (message-topic message))
      (mailbox-put (bridge-outbox bridge) (list rule message expires-at))))

(defun bridge-local-message (bridge rule message)
  "A local subscription's function: queue MESSAGE if RULE is the first :OUT
rule matching it, so overlapping rules forward it once."
  (when (eq rule (first-rule bridge (message-topic message) #'rule-out-p
                             #'bridge-rule-local-filter))
    (let ((interval (getf (message-properties message) :message-expiry-interval)))
      (bridge-enqueue bridge rule message (and interval (+ (now) interval))))))

(defun attach-local-subscriptions (broker bridge)
  "Subscribe locally for the :OUT and :BOTH rules, skipping messages the
bridge itself published, and queue the retained messages they match.
Broker lock held, so no message falls between the two."
  (let ((origin (bridge-origin bridge))
        (rules (remove-if-not #'rule-out-p (bridge-rules bridge))))
    (setf (bridge-local-subscriptions bridge)
          (loop for rule in rules
                collect (let ((rule rule))
                          (make-local-subscription
                           (bridge-rule-local-filter rule)
                           (lambda (message) (bridge-local-message bridge rule message))
                           origin))))
    (setf (broker-local-subscriptions broker)
          (append (broker-local-subscriptions broker) (bridge-local-subscriptions bridge)))
    (dolist (rule rules)
      (dolist (stored (live-retained broker (bridge-rule-local-filter rule)))
        (let ((message (stored-message-message stored)))
          (when (and (not (equal origin (stored-message-origin stored)))
                     (eq rule (first-rule bridge (message-topic message) #'rule-out-p
                                          #'bridge-rule-local-filter)))
            (bridge-enqueue bridge rule message (stored-message-expires-at stored))))))))

(defun detach-local-subscriptions (broker bridge)
  "Broker lock held."
  (setf (broker-local-subscriptions broker)
        (remove-if (lambda (ls) (member ls (bridge-local-subscriptions bridge)))
                   (broker-local-subscriptions broker))
        (bridge-local-subscriptions bridge) '()))

(defun await-client (bridge client)
  "Wait until CLIENT is connected or reconnecting (when a publish is sent or
queued by the client). Returns NIL if the bridge stops first."
  (loop
    (when (bridge-stopping-p bridge) (return nil))
    (when (with-client-lock (client) (or (connectedp client) (reconnecting-p client)))
      (return t))
    (bridge-wait bridge 0.2)))

(defun forward-out (bridge rule message expires-at)
  "Publish MESSAGE to the remote broker. QoS 1 and 2 messages go into the
client's session store, which keeps them until the remote broker acknowledges
them; they are not waited for."
  (let* ((client (bridge-client bridge))
         (topic (message-topic message))
         (remote (swap-prefix topic (bridge-rule-local-prefix rule)
                              (bridge-rule-remote-prefix rule)))
         (qos (min (message-qos message) (bridge-rule-qos rule))))
    (unless remote
      (count-dropped bridge "~s maps to no valid remote topic" topic)
      (return-from forward-out))
    (loop
      (unless (await-client bridge client) (return))
      (let ((props (bridged-properties (message-properties message))))
        (when expires-at
          (let ((remaining (ceiling (- expires-at (now)))))
            (when (<= remaining 0)
              (count-dropped bridge "message on ~s expired" topic)
              (return))
            (setf props (list* :message-expiry-interval remaining
                               (plist-remove props :message-expiry-interval)))))
        (handler-case
            ;; Fit the remote broker's limits from CONNACK rather than fail.
            (handler-bind ((operation-failed
                             (lambda (c)
                               (let ((r (or (find-restart 'downgrade-qos c)
                                            (find-restart 'publish-without-retain c))))
                                 (when r (invoke-restart r)))))
                           (invalid-publish-property
                             (lambda (c)
                               (let ((r (find-restart 'drop-property c)))
                                 (when r (invoke-restart r))))))
              (publish client remote (message-payload message)
                       :qos qos :retain (message-retain message) :properties props
                       :wait nil)
              (with-bridge-lock (bridge)
                (incf (bridge-messages-out bridge)))
              (return))
          ;; The client gave up between AWAIT-CLIENT and the publish.
          (not-connected () nil)
          (error (e)
            (count-dropped bridge "cannot forward message on ~s: ~a" topic e)
            (return)))))))

(defun bridge-forwarder-loop (bridge)
  (let ((outbox (bridge-outbox bridge)))
    (loop
      (let ((item (mailbox-get outbox)))
        (when (or (eq item :stop) (bridge-stopping-p bridge)) (return))
        (destructuring-bind (rule message expires-at) item
          (handler-case (forward-out bridge rule message expires-at)
            (error (e)
              (log-event :error "bridge ~a forwarder: ~a" (bridge-name bridge) e))))))))

;;; ------------------------------------------------------------------
;;; Lifecycle

(defun start-bridge (broker bridge)
  "Start BRIDGE for BROKER: subscribe locally and start connecting."
  (when (bridge-running bridge)
    (return-from start-bridge bridge))
  (setf (bridge-broker bridge) broker
        (bridge-client bridge) (make-bridge-client bridge)
        (bridge-outbox bridge) (make-mailbox)
        (bridge-subscribed bridge) nil)
  (with-bridge-lock (bridge)
    (setf (bridge-running bridge) t))
  (with-broker-lock (broker)
    (attach-local-subscriptions broker bridge))
  (log-event :info "bridge ~a: connecting to ~a" (bridge-name bridge) (bridge-address bridge))
  (setf (bridge-forwarder bridge)
        (spawn (format nil "mqtt5 bridge ~a forwarder" (bridge-name bridge))
               (lambda () (bridge-forwarder-loop bridge)))
        (bridge-supervisor bridge)
        (spawn (format nil "mqtt5 bridge ~a" (bridge-name bridge))
               (lambda () (bridge-supervisor-loop bridge))))
  bridge)

(defun stop-bridge (bridge)
  "Stop BRIDGE: unsubscribe locally and disconnect. Local messages not yet
handed to the client are discarded; QoS 1/2 messages the client holds stay in
its session store for the next start. Called without the broker lock."
  (unless (bridge-running bridge)
    (return-from stop-bridge bridge))
  (let ((broker (bridge-broker bridge)))
    (with-bridge-lock (bridge)
      (setf (bridge-running bridge) nil)
      (cv-broadcast (bridge-cv bridge)))
    (with-broker-lock (broker)
      (detach-local-subscriptions broker bridge))
    (mailbox-put (bridge-outbox bridge) :stop)
    ;; The supervisor may be in CONNECT, which takes up to its timeout.
    (join-quietly (bridge-supervisor bridge) (+ (bridge-connect-timeout bridge) 5))
    (ignore-errors (disconnect (bridge-client bridge)))
    (join-quietly (bridge-forwarder bridge))
    (setf (bridge-supervisor bridge) nil
          (bridge-forwarder bridge) nil)
    (log-event :info "bridge ~a stopped" (bridge-name bridge)))
  bridge)

(defun start-bridges (broker)
  "Called by START-BROKER."
  (dolist (b (with-broker-lock (broker)
               ;; Lists of MAKE-BRIDGE arguments given to MAKE-INSTANCE.
               (setf (broker-bridge-list broker)
                     (mapcar #'ensure-bridge (broker-bridge-list broker)))
               (copy-list (broker-bridge-list broker))))
    (start-bridge broker b)))

(defun stop-bridges (broker)
  "Called by STOP-BROKER, before it disconnects clients."
  (dolist (b (with-broker-lock (broker) (copy-list (broker-bridge-list broker))))
    (stop-bridge b)))

;;; ------------------------------------------------------------------
;;; Public interface

(defun broker-bridges (broker)
  "BROKER's bridges, in the order they were added."
  (with-broker-lock (broker) (copy-list (broker-bridge-list broker))))

(defun broker-bridge (broker name)
  "The bridge of BROKER called NAME, or NIL."
  (find name (broker-bridges broker) :key #'bridge-name :test #'string=))

(defun broker-add-bridge (broker bridge)
  "Add BRIDGE (a bridge from MAKE-BRIDGE, or a list of MAKE-BRIDGE arguments)
to BROKER, starting it if the broker is running. Returns the bridge."
  (let ((bridge (ensure-bridge bridge))
        (start nil))
    (with-broker-lock (broker)
      (when (find (bridge-name bridge) (broker-bridge-list broker)
                  :key #'bridge-name :test #'string=)
        (error 'mqtt-error :message (format nil "broker already has a bridge named ~s"
                                            (bridge-name bridge))))
      (when (bridge-running bridge)
        (error 'mqtt-error :message (format nil "bridge ~s is already running"
                                            (bridge-name bridge))))
      (setf (broker-bridge-list broker) (append (broker-bridge-list broker) (list bridge))
            start (broker-running broker)))
    (when start (start-bridge broker bridge))
    bridge))

(defun broker-remove-bridge (broker bridge)
  "Stop and remove BRIDGE (a bridge, or its name) from BROKER. Returns true if
it was there."
  (let ((found nil))
    (with-broker-lock (broker)
      (setf found (find-if (lambda (b) (if (stringp bridge)
                                           (string= bridge (bridge-name b))
                                           (eq bridge b)))
                           (broker-bridge-list broker)))
      (when found
        (setf (broker-bridge-list broker) (remove found (broker-bridge-list broker)))))
    (when found
      (stop-bridge found)
      t)))
