;;;; client-persistence.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; A client's session state in a store (store.lisp), so that a client
;;;; process that restarts can finish what it started (4.1): QoS 1/2
;;;; publishes not yet acknowledged (in order, with their packet identifiers
;;;; and state), the QoS 2 packet identifiers it has received but not yet
;;;; seen released, and a client identifier the server assigned.
;;;;
;;;; Records that later packets depend on are made durable first:
;;;;   - a publish's record before its PUBLISH is sent;
;;;;   - the PUBREL state before PUBREL is sent, so a QoS 2 message is never
;;;;     resent as a new PUBLISH once the server may have released its packet
;;;;     identifier;
;;;;   - a received QoS 2 packet identifier before PUBREC is sent, so the
;;;;     server's resend after a restart is recognised as a duplicate.
;;;;
;;;; Losing the connection does not remove a publish from the store: the
;;;; next CONNECT, from this client object or a new one on the same store,
;;;; resends it. Only its acknowledgement, a server that has lost the session,
;;;; or a clean start does.
;;;;
;;;; Functions here are called with the client lock held unless noted.

(in-package #:mqtt5)

(defconstant +crec-client-id+ 1)    ; client-id
(defconstant +crec-publish+ 2)      ; packet-id seq state packet
(defconstant +crec-sent+ 3)         ; packet-id
(defconstant +crec-pubrel+ 4)       ; packet-id
(defconstant +crec-done+ 5)         ; packet-id
(defconstant +crec-qos2+ 6)         ; packet-id
(defconstant +crec-qos2-delete+ 7)  ; packet-id
(defconstant +crec-qos2-clear+ 8)

(defun op-state-code (state)
  (ecase state ((:storing :queued) 0) (:sent 1) (:pubrel 2)))

(defun client-publish-record (id seq state octets)
  (record (b +crec-publish+)
    (put-uint b id)
    (put-uint b seq)
    (put-u8 b (op-state-code state))
    (put-blob b octets)))

(defun client-id-only-record (type id)
  (record (b type) (put-uint b id)))

(defun client-persist (client record)
  "Append RECORD to the client's session store. Returns its LSN, or NIL
without a store."
  (let ((store (client-session-store client)))
    (when (and store (client-store-open client))
      (store-append store record))))

(defun wait-durable (client lsn)
  "Wait, without the client lock, until LSN is durable."
  (let ((store (client-session-store client)))
    (when (and store lsn (not (store-wait store lsn)))
      (log-event :error "client ~a: session store failed; continuing without it"
                 (client-client-id client)))))

(defun wait-all-durable (client)
  "Wait, without the client lock, until everything appended is durable."
  (let ((store (client-session-store client)))
    (when store
      (wait-durable client (store-pending-lsn store)))))

;;; Recording changes

(defun store-publish-op (client op)
  "Record a new publish OP. Returns the LSN to wait for before sending it."
  (when (client-store-open client)
    (let ((octets (encode-packet (op-packet op))))
      (setf (gethash (op-packet-id op) (client-stored-ops client)) (cons op octets))
      (client-persist client (client-publish-record (op-packet-id op) (op-seq op)
                                                    (op-state op) octets)))))

(defun stored-op-p (client op)
  (let ((entry (gethash (op-packet-id op) (client-stored-ops client))))
    (and entry (eq (car entry) op))))

(defun store-op-sent (client op)
  (when (stored-op-p client op)
    (client-persist client (client-id-only-record +crec-sent+ (op-packet-id op)))))

(defun store-op-pubrel (client op)
  "Returns the LSN to wait for before sending PUBREL."
  (when (stored-op-p client op)
    (client-persist client (client-id-only-record +crec-pubrel+ (op-packet-id op)))))

(defun forget-op (client op)
  "OP is finished for good: acknowledged, refused, or its session is gone."
  (when (stored-op-p client op)
    (remhash (op-packet-id op) (client-stored-ops client))
    (client-persist client (client-id-only-record +crec-done+ (op-packet-id op)))
    (compact-client-store client)))

(defun store-inbound-qos2 (client id)
  (client-persist client (client-id-only-record +crec-qos2+ id)))

(defun store-inbound-qos2-delete (client id)
  (client-persist client (client-id-only-record +crec-qos2-delete+ id)))

(defun store-inbound-qos2-clear (client)
  (client-persist client (record (b +crec-qos2-clear+))))

(defun store-client-id (client)
  (let ((id (client-client-id client)))
    (when (plusp (length id))
      (client-persist client (record (b +crec-client-id+) (put-string b id))))))

;;; Snapshots

(defun client-snapshot-records (client)
  (append
   (let ((id (client-client-id client)))
     (when (plusp (length id))
       (list (record (b +crec-client-id+) (put-string b id)))))
   (loop for (op . octets) being the hash-values of (client-stored-ops client)
         collect (client-publish-record (op-packet-id op) (op-seq op) (op-state op) octets))
   (loop for id being the hash-keys of (client-inbound-qos2 client)
         collect (client-id-only-record +crec-qos2+ id))))

(defun compact-client-store (client)
  (let ((store (client-session-store client)))
    (when (and store (client-store-open client) (store-compact-wanted-p store))
      (store-replace store (client-snapshot-records client)))))

;;; Opening and restoring

(defun load-client-records (records)
  "The client id, the publishes as a list of (packet-id seq state octets)
sorted by seq, and the inbound QoS 2 packet identifiers in RECORDS."
  (let ((client-id nil)
        (ops (make-hash-table))
        (qos2 (make-hash-table)))
    (dolist (r records)
      (let ((ib (make-ibuf r)))
        (record-case (get-u8 ib)
          (+crec-client-id+ (setf client-id (get-string ib)))
          (+crec-publish+
           (let* ((id (get-uint ib))
                  (seq (get-uint ib))
                  (state (ecase (get-u8 ib) (0 :queued) (1 :sent) (2 :pubrel)))
                  (octets (get-blob ib)))
             (setf (gethash id ops) (list id seq state octets))))
          (+crec-sent+
           (let ((e (gethash (get-uint ib) ops)))
             (when e (setf (third e) :sent))))
          (+crec-pubrel+
           (let ((e (gethash (get-uint ib) ops)))
             (when e (setf (third e) :pubrel))))
          (+crec-done+ (remhash (get-uint ib) ops))
          (+crec-qos2+ (setf (gethash (get-uint ib) qos2) t))
          (+crec-qos2-delete+ (remhash (get-uint ib) qos2))
          (+crec-qos2-clear+ (clrhash qos2)))))
    (values client-id
            (sort (loop for e being the hash-values of ops collect e) #'< :key #'second)
            (loop for id being the hash-keys of qos2 collect id))))

(defun open-session-store (client)
  "Before a CONNECT: open the client's store if it is not open, and take
the session state from it. With a clean start the stored state is discarded
(3.1.2.4)."
  (let ((store (client-session-store client)))
    (when (and store (not (client-store-open client)))
      (let ((records (store-open store)))
        (handler-bind ((error (lambda (e)
                                (declare (ignore e))
                                (ignore-errors (store-close store)))))
          (clrhash (client-stored-ops client))
          (unless (client-clean-start client)
            (multiple-value-bind (client-id ops qos2) (load-client-records records)
              (when (and client-id (zerop (length (client-client-id client))))
                ;; Resume the session under the identifier the server gave us.
                (setf (client-client-id client) client-id))
              (when (or (null client-id) (equal client-id (client-client-id client)))
                (loop for (id seq state octets) in ops
                      do (let ((op (make-op :publish :packet-id id
                                                     :packet (decode-packet-octets octets))))
                           (setf (op-state op) state
                                 (op-seq op) seq
                                 (gethash id (client-stored-ops client)) (cons op octets))))
                (clrhash (client-inbound-qos2 client))
                (dolist (id qos2) (setf (gethash id (client-inbound-qos2 client)) t)))))
          (setf (client-store-open client) t)
          (store-replace store (client-snapshot-records client))
          (store-start store (lambda (condition)
                               (log-event :error "client ~a: session store failed: ~a"
                                          (client-client-id client) condition))))))
    (when (and store (client-clean-start client))
      ;; A clean start ends the old session on both sides.
      (clrhash (client-stored-ops client))
      (clrhash (client-inbound-qos2 client))
      (store-replace store (client-snapshot-records client)))
    (when store
      (restore-stored-ops client))))

(defun restore-stored-ops (client)
  "Make the stored publishes outstanding operations again, in their original
order, for those not already outstanding. Nobody waits for them; they
complete when the server acknowledges them."
  (let ((entries (sort (loop for e being the hash-values of (client-stored-ops client)
                             collect e)
                       #'< :key (lambda (e) (op-seq (car e))))))
    (dolist (entry entries)
      (let* ((old (car entry))
             (id (op-packet-id old))
             (current (gethash id (client-ops client))))
        (unless (and current (not (op-done current)))
          (let ((op (make-op :publish :packet-id id :packet (op-packet old))))
            (setf (op-state op) (if (eq (op-state old) :storing) :queued (op-state old))
                  (packet-dup (op-packet op)) nil)
            (register-op client op)
            (when (member (op-state op) '(:sent :pubrel))
              (incf (client-sent-count client)))
            (setf (car entry) op)))))
    (let ((max (loop for id being the hash-keys of (client-stored-ops client) maximize id)))
      (when (and max (> max (client-next-packet-id client)))
        (setf (client-next-packet-id client) max)))))

(defun close-session-store (client)
  "After the client's threads have stopped."
  (let ((store (client-session-store client)))
    (when (and store (client-store-open client))
      (setf (client-store-open client) nil)
      (store-close store))))
