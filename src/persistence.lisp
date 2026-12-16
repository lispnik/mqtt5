;;;; persistence.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Broker state in a store (store.lisp): the records describing it, the
;;;; functions the broker calls as its state changes, loading on start, and
;;;; snapshots.
;;;;
;;;; What is kept: sessions with a session expiry interval (their
;;;; subscriptions, queued and in-flight QoS 1/2 messages, and QoS 2 packet
;;;; identifiers received), the will of every connected client, and retained
;;;; messages (except $SYS ones). Message bodies are written once and shared
;;;; by reference; a message record is deleted when nothing refers to it.
;;;;
;;;; Times are written as universal times, so message and session expiry
;;;; keep counting while the broker is down. A session whose client was
;;;; connected when the broker stopped is restored as disconnected at load
;;;; time: its will is published after its will delay (3.1.2.5) unless the
;;;; client reconnects first, and its session expiry starts then.
;;;;
;;;; Every function here that changes or reads broker state is called with
;;;; the broker lock held.

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; Records

(defconstant +rec-message+ 1)          ; id topic payload qos retain properties expiry origin
(defconstant +rec-message-delete+ 2)   ; id
(defconstant +rec-session+ 3)          ; client-id expiry-interval connected expires-at
                                        ; will-id will-delay will-at
(defconstant +rec-session-delete+ 4)   ; client-id
(defconstant +rec-subscribe+ 5)        ; client-id key filter options share-name identifier
(defconstant +rec-unsubscribe+ 6)      ; client-id key
(defconstant +rec-delivery+ 7)         ; client-id id message-id qos retain sub-ids
(defconstant +rec-delivery-sent+ 8)    ; id packet-id seq
(defconstant +rec-delivery-pubrel+ 9)  ; id
(defconstant +rec-delivery-delete+ 10) ; id
(defconstant +rec-qos2+ 11)            ; client-id packet-id
(defconstant +rec-qos2-delete+ 12)     ; client-id packet-id
(defconstant +rec-retain+ 13)          ; topic message-id
(defconstant +rec-retain-delete+ 14)   ; topic

(defun message-record (stored &optional (id (stored-message-id stored)))
  "STORED's record. Its message, expiry and origin never change once it has
an id, so a snapshot may encode it later, given the id it had."
  (let ((msg (stored-message-message stored)))
    (record (b +rec-message+)
      (put-uint b id)
      (put-string b (message-topic msg))
      (put-blob b (message-payload msg))
      (put-u8 b (message-qos msg))
      (put-u8 b (if (message-retain msg) 1 0))
      (encode-properties b (filter-properties (message-properties msg) :publish) :publish)
      (put-time b (stored-message-expires-at stored))
      (put-opt-string b (stored-message-origin stored)))))

(defun session-fields (session)
  "SESSION's recorded fields, as arguments for %SESSION-RECORD."
  (let ((will (session-logged-will session)))
    (list (session-client-id session) (session-expiry-interval session)
          (and (session-connection session) t) (session-expires-at session)
          (if will (stored-message-id will) 0)
          (session-will-delay session) (session-will-at session))))

(defun %session-record (client-id expiry-interval connected expires-at will-id
                        will-delay will-at)
  (record (b +rec-session+)
    (put-string b client-id)
    (put-uint b expiry-interval)
    (put-u8 b (if connected 1 0))
    (put-time b expires-at)
    (put-uint b will-id)
    (put-uint b will-delay)
    (put-time b will-at)))

(defun session-record (session)
  (apply #'%session-record (session-fields session)))

(defun subscription-record (client-id key entry)
  "Sub-entries are replaced, never changed, so a snapshot may encode one later."
  (let ((s (sub-entry-subscription entry)))
    (record (b +rec-subscribe+)
      (put-string b client-id)
      (put-string b key)
      (put-string b (sub-entry-filter entry))
      (put-u8 b (logior (subscription-qos s)
                        (if (subscription-no-local s) #x04 0)
                        (if (subscription-retain-as-published s) #x08 0)
                        (ash (subscription-retain-handling s) 4)))
      (put-opt-string b (sub-entry-share-name entry))
      (put-uint b (or (sub-entry-identifier entry) 0)))))

(defun %delivery-record (client-id id message-id qos retain sub-ids)
  (record (b +rec-delivery+)
    (put-string b client-id)
    (put-uint b id)
    (put-uint b message-id)
    (put-u8 b qos)
    (put-u8 b (if retain 1 0))
    (put-uint b (length sub-ids))
    (dolist (sub-id sub-ids) (put-uint b sub-id))))

(defun delivery-record (session d)
  (%delivery-record (session-client-id session) (delivery-id d)
                    (stored-message-id (delivery-stored d))
                    (delivery-qos d) (delivery-retain d) (delivery-sub-ids d)))

(defun %delivery-sent-record (id packet-id seq)
  (record (b +rec-delivery-sent+)
    (put-uint b id)
    (put-uint b packet-id)
    (put-uint b seq)))

(defun delivery-sent-record (d)
  (%delivery-sent-record (delivery-id d) (delivery-packet-id d) (delivery-seq d)))

(defun id-record (type id)
  (record (b type) (put-uint b id)))

(defun client-id-record (type client-id &optional packet-id)
  (record (b type)
    (put-string b client-id)
    (when packet-id (put-uint b packet-id))))

(defun retain-record (topic message-id)
  (record (b +rec-retain+)
    (put-string b topic)
    (put-uint b message-id)))

(defun topic-record (type topic)
  (record (b type) (put-string b topic)))

;;; ------------------------------------------------------------------
;;; Recording changes (broker lock held)

(defun persist (broker record)
  (store-append (broker-store broker) record))

(defun session-persistent-p (broker session)
  "True if SESSION's subscriptions and messages are kept: it outlives its
connection."
  (and (broker-store broker)
       (not (session-ended session))
       (plusp (session-expiry-interval session))))

(defun session-logged-p (broker session)
  (and (broker-store broker) (session-logged session) (not (session-ended session))))

(defun sys-topic-p (topic)
  (and (>= (length topic) 5) (string= "$SYS/" topic :end2 5)))

(defun message-ref (broker stored)
  "Count a stored reference to STORED, writing its record on the first."
  (unless (stored-message-id stored)
    (setf (stored-message-id stored) (incf (broker-next-message-id broker)))
    (persist broker (message-record stored)))
  (incf (stored-message-refs stored)))

(defun message-unref (broker stored)
  (when (and stored (stored-message-id stored))
    (when (<= (decf (stored-message-refs stored)) 0)
      (persist broker (id-record +rec-message-delete+ (stored-message-id stored)))
      (setf (stored-message-id stored) nil
            (stored-message-refs stored) 0))))

(defun persist-session (broker session)
  "Record SESSION's expiry, will and whether it is connected. Sessions that
end with their connection are recorded only for their will."
  (when (and (broker-store broker)
             (not (session-ended session))
             (or (session-logged session)
                 (plusp (session-expiry-interval session))
                 (session-will session)))
    (let ((will (session-will session))
          (old (session-logged-will session)))
      (unless (eq will old)
        (when will (message-ref broker will))
        (setf (session-logged-will session) will))
      (setf (session-logged session) t)
      (persist broker (session-record session))
      (unless (eq will old)
        (message-unref broker old)))))

(defun persist-session-end (broker session)
  "SESSION is gone: delete its records and release the messages it held."
  (when (session-logged-p broker session)
    (persist broker (client-id-record +rec-session-delete+ (session-client-id session))))
  (when (broker-store broker)
    (flet ((release (d)
             (when (delivery-id d)
               (setf (delivery-id d) nil)
               (message-unref broker (delivery-stored d)))))
      (loop for d being the hash-values of (session-inflight session) do (release d))
      (loop for cell on (fifo-head (session-pending session)) do (release (car cell))))
    (message-unref broker (session-logged-will session))
    (setf (session-logged-will session) nil))
  (setf (session-logged session) nil
        (session-ended session) t))

(defun persist-subscription (broker session key entry)
  (when (session-persistent-p broker session)
    (persist broker (subscription-record (session-client-id session) key entry))))

(defun persist-unsubscription (broker session key)
  (when (session-logged-p broker session)
    (persist broker (record (b +rec-unsubscribe+)
                      (put-string b (session-client-id session))
                      (put-string b key)))))

(defun persist-delivery (broker session d)
  "D was queued for SESSION."
  (when (session-persistent-p broker session)
    (setf (delivery-id d) (incf (broker-next-delivery-id broker)))
    (message-ref broker (delivery-stored d))
    (persist broker (delivery-record session d))))

(defun persist-delivery-sent (broker d)
  (when (and (broker-store broker) (delivery-id d))
    (persist broker (delivery-sent-record d))))

(defun persist-delivery-pubrel (broker d)
  (when (and (broker-store broker) (delivery-id d))
    (persist broker (id-record +rec-delivery-pubrel+ (delivery-id d)))))

(defun drop-delivery (broker d)
  "D is finished (acknowledged, expired or discarded)."
  (when (and (broker-store broker) (delivery-id d))
    (persist broker (id-record +rec-delivery-delete+ (delivery-id d)))
    (setf (delivery-id d) nil)
    (message-unref broker (delivery-stored d))))

(defun persist-inbound-qos2 (broker session packet-id)
  (when (session-persistent-p broker session)
    (persist broker (client-id-record +rec-qos2+ (session-client-id session) packet-id))))

(defun persist-inbound-qos2-delete (broker session packet-id)
  (when (session-logged-p broker session)
    (persist broker (client-id-record +rec-qos2-delete+ (session-client-id session)
                                      packet-id))))

(defun set-retained (broker topic stored)
  "Retain STORED on TOPIC, or with STORED NIL delete TOPIC's retained message."
  (let* ((table (broker-retained broker))
         (old (gethash topic table)))
    (if stored
        (setf (gethash topic table) stored)
        (remhash topic table))
    (when (and (broker-store broker) (not (sys-topic-p topic)))
      (cond (stored
             (message-ref broker stored)
             (persist broker (retain-record topic (stored-message-id stored))))
            (old
             (persist broker (topic-record +rec-retain-delete+ topic))))
      (message-unref broker old))))

;;; ------------------------------------------------------------------
;;; Snapshot: the whole state as records. Under the broker lock only the
;;; values each record needs are captured; encoding them (copying payloads,
;;; computing checksums) happens when the store calls the returned function,
;;; on its own thread for a file store, so compaction does not hold up
;;; traffic for long.

(defun snapshot-records (broker)
  "A function returning the records of BROKER's current kept state. Broker
lock held."
  (let ((out '())
        (written (make-hash-table)))
    (macrolet ((emit (form) `(push (lambda () ,form) out)))
      (labels ((emit-message (stored)
                 (let ((id (stored-message-id stored)))
                   (unless (gethash id written)
                     (setf (gethash id written) t)
                     (emit (message-record stored id)))))
               (emit-delivery (client-id d)
                 (let ((id (delivery-id d))
                       (stored (delivery-stored d))
                       (qos (delivery-qos d))
                       (retain (delivery-retain d))
                       (sub-ids (delivery-sub-ids d))
                       (packet-id (delivery-packet-id d))
                       (seq (delivery-seq d))
                       (pubrel (eq (delivery-state d) :pubrel)))
                   (when id
                     (emit-message stored)
                     (let ((message-id (stored-message-id stored)))
                       (emit (%delivery-record client-id id message-id qos retain sub-ids)))
                     (when packet-id
                       (emit (%delivery-sent-record id packet-id seq))
                       (when pubrel
                         (emit (id-record +rec-delivery-pubrel+ id))))))))
        (loop for s being the hash-values of (broker-sessions broker)
              when (and (session-logged s) (not (session-ended s)))
                do (let ((client-id (session-client-id s))
                         (will (session-logged-will s))
                         (fields (session-fields s)))
                     (when will (emit-message will))
                     (emit (apply #'%session-record fields))
                     (when (plusp (session-expiry-interval s))
                       (maphash (lambda (key entry)
                                  (emit (subscription-record client-id key entry)))
                                (session-subscriptions s))
                       (maphash (lambda (packet-id v)
                                  (declare (ignore v))
                                  (emit (client-id-record +rec-qos2+ client-id packet-id)))
                                (session-inbound-qos2 s)))
                     (loop for d being the hash-values of (session-inflight s)
                           do (emit-delivery client-id d))
                     (loop for cell on (fifo-head (session-pending s))
                           do (emit-delivery client-id (car cell)))))
        (maphash (lambda (topic stored)
                   (let ((id (stored-message-id stored)))
                     (when (and id (not (sys-topic-p topic)))
                       (emit-message stored)
                       (emit (retain-record topic id)))))
                 (broker-retained broker))))
    (let ((thunks (nreverse out)))
      (lambda () (mapcar #'funcall thunks)))))

(defun compact-store (broker)
  "Replace the store's contents with a snapshot if it has grown. Broker lock
held."
  (let ((store (broker-store broker)))
    (when (and store (store-compact-wanted-p store))
      (store-replace store (snapshot-records broker)))))

;;; ------------------------------------------------------------------
;;; Loading (broker lock held, before the broker starts serving)

(defun load-broker-state (broker records)
  "Rebuild sessions, subscriptions and retained messages from RECORDS."
  (let ((messages (make-hash-table))                  ; id -> stored-message
        (sessions (broker-sessions broker))
        (connected (make-hash-table :test 'equal))    ; client ids recorded as connected
        (deliveries (make-hash-table))                ; delivery id -> session
        (by-session (make-hash-table :test 'eq))      ; session -> (delivery id -> delivery)
        (max-message 0)
        (max-delivery 0))
    (labels ((session (client-id)
               (or (gethash client-id sessions)
                   (setf (gethash client-id sessions) (make-session client-id))))
             (session-deliveries (s)
               (or (gethash s by-session)
                   (setf (gethash s by-session) (make-hash-table))))
             (message (id)
               (or (gethash id messages)
                   (malformed "store record refers to unknown message ~d" id)))
             (delivery (id)
               (let ((s (gethash id deliveries)))
                 (and s (gethash id (gethash s by-session)))))
             (forget-delivery (id)
               (let ((s (gethash id deliveries)))
                 (when s
                   (remhash id (gethash s by-session))
                   (remhash id deliveries)))))
      (dolist (r records)
        (let ((ib (make-ibuf r)))
          (record-case (get-u8 ib)
            (+rec-message+
             (let* ((id (get-uint ib))
                    (topic (get-string ib))
                    (payload (get-blob ib))
                    (qos (get-u8 ib))
                    (retain (= 1 (get-u8 ib)))
                    (properties (decode-properties ib :publish))
                    (expires-at (get-time ib))
                    (origin (get-opt-string ib))
                    (stored (make-stored-message
                             (make-message :topic topic :payload payload :qos qos
                                           :retain retain :properties properties)
                             :expires-at expires-at :origin origin)))
               (setf (stored-message-id stored) id
                     (gethash id messages) stored
                     max-message (max max-message id))))
            (+rec-message-delete+
             (remhash (get-uint ib) messages))
            (+rec-session+
             (let* ((s (session (get-string ib))))
               (setf (session-expiry-interval s) (get-uint ib)
                     (gethash (session-client-id s) connected) (= 1 (get-u8 ib))
                     (session-expires-at s) (get-time ib)
                     (session-will s) (let ((id (get-uint ib)))
                                        (and (plusp id) (message id)))
                     (session-will-delay s) (get-uint ib)
                     (session-will-at s) (get-time ib))))
            (+rec-session-delete+
             (let* ((client-id (get-string ib))
                    (s (gethash client-id sessions)))
               (when s
                 (let ((table (gethash s by-session)))
                   (when table
                     (loop for id being the hash-keys of table do (remhash id deliveries))))
                 (remhash s by-session)
                 (remhash client-id sessions)
                 (remhash client-id connected))))
            (+rec-subscribe+
             (let* ((s (session (get-string ib)))
                    (key (get-string ib))
                    (filter (get-string ib))
                    (options (get-u8 ib))
                    (share-name (get-opt-string ib))
                    (identifier (get-uint ib))
                    (sub (make-subscription filter
                                            :qos (logand options 3)
                                            :no-local (logbitp 2 options)
                                            :retain-as-published (logbitp 3 options)
                                            :retain-handling (ldb (byte 2 4) options))))
               (setf (gethash key (session-subscriptions s))
                     (make-sub-entry sub filter share-name (and (plusp identifier) identifier)))))
            (+rec-unsubscribe+
             (let* ((s (session (get-string ib))))
               (remhash (get-string ib) (session-subscriptions s))))
            (+rec-delivery+
             (let* ((s (session (get-string ib)))
                    (id (get-uint ib))
                    (stored (message (get-uint ib)))
                    (qos (get-u8 ib))
                    (retain (= 1 (get-u8 ib)))
                    (sub-ids (loop repeat (get-uint ib) collect (get-uint ib)))
                    (d (make-delivery stored qos retain sub-ids)))
               (setf (delivery-id d) id
                     (gethash id (session-deliveries s)) d
                     (gethash id deliveries) s
                     max-delivery (max max-delivery id))))
            (+rec-delivery-sent+
             (let* ((d (delivery (get-uint ib)))
                    (packet-id (get-uint ib))
                    (seq (get-uint ib)))
               (when d
                 (setf (delivery-packet-id d) packet-id
                       (delivery-seq d) seq
                       (delivery-state d) :publish))))
            (+rec-delivery-pubrel+
             (let ((d (delivery (get-uint ib))))
               (when d (setf (delivery-state d) :pubrel))))
            (+rec-delivery-delete+
             (forget-delivery (get-uint ib)))
            (+rec-qos2+
             (let ((s (session (get-string ib))))
               (setf (gethash (get-uint ib) (session-inbound-qos2 s)) t)))
            (+rec-qos2-delete+
             (let ((s (session (get-string ib))))
               (remhash (get-uint ib) (session-inbound-qos2 s))))
            (+rec-retain+
             (let ((topic (get-string ib)))
               (setf (gethash topic (broker-retained broker)) (message (get-uint ib)))))
            (+rec-retain-delete+
             (remhash (get-string ib) (broker-retained broker))))))
      ;; Assemble the sessions.
      (loop for s being the hash-values of sessions
            do (let* ((table (gethash s by-session))
                      (ds (and table (sort (loop for d being the hash-values of table collect d)
                                           #'< :key #'delivery-id)))
                      (last-sent nil))
                 (dolist (d ds)
                   (incf (stored-message-refs (delivery-stored d)))
                   (if (delivery-packet-id d)
                       (progn
                         (setf (gethash (delivery-packet-id d) (session-inflight s)) d)
                         (when (or (null last-sent) (> (delivery-seq d) (delivery-seq last-sent)))
                           (setf last-sent d)))
                       (fifo-push (session-pending s) d)))
                 (when last-sent
                   (setf (session-next-seq s) (delivery-seq last-sent)
                         (session-next-packet-id s) (delivery-packet-id last-sent)))
                 (let ((will (session-will s)))
                   (when will
                     (incf (stored-message-refs will)))
                   (setf (session-logged-will s) will
                         (session-logged s) t))
                 (when (gethash (session-client-id s) connected)
                   ;; Its client was connected when the broker stopped: it
                   ;; disconnects now.
                   (let ((interval (session-expiry-interval s)))
                     (setf (session-will-at s) (and (session-will s)
                                                    (+ (now) (session-will-delay s)))
                           (session-expires-at s) (if (= interval #xFFFFFFFF)
                                                      nil
                                                      (+ (now) interval)))))
                 (maphash (lambda (key entry)
                            (declare (ignore key))
                            (trie-insert (broker-trie broker) (sub-entry-filter entry)
                                         (session-client-id s) entry
                                         :share-name (sub-entry-share-name entry)))
                          (session-subscriptions s))))
      (loop for stored being the hash-values of (broker-retained broker)
            do (incf (stored-message-refs stored)))
      (setf (broker-next-message-id broker) max-message
            (broker-next-delivery-id broker) max-delivery)
      (log-event :info "loaded ~d session~:p and ~d retained message~:p from the store"
                 (hash-table-count sessions) (hash-table-count (broker-retained broker))))))
