;;;; conditions.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5)

(define-condition mqtt-error (error)
  ((message :initarg :message :initform nil :reader error-message))
  (:report (lambda (c s)
             (format s "MQTT error~@[: ~a~]" (error-message c)))))

(define-condition mqtt-protocol-violation (mqtt-error)
  ((reason-code :initarg :reason-code :initform #x82 :reader error-reason-code))
  (:documentation "The peer sent something that violates MQTT v5. The reason
code is the one to report in the DISCONNECT (or CONNACK) packet.")
  (:report (lambda (c s)
             (format s "MQTT ~a (0x~2,'0x)~@[: ~a~]"
                     (reason-code-description (error-reason-code c))
                     (error-reason-code c)
                     (error-message c)))))

(define-condition malformed-packet (mqtt-protocol-violation) ()
  (:default-initargs :reason-code #x81))

(define-condition protocol-error (mqtt-protocol-violation) ()
  (:default-initargs :reason-code #x82))

(define-condition invalid-reason-code (protocol-error)
  ((code :initarg :code :reader invalid-reason-code-code)
   (packet-kind :initarg :packet-kind :reader invalid-reason-code-packet-kind))
  (:documentation "A packet carried a reason code its type does not allow.
Signalled with the restarts ACCEPT-REASON-CODE and USE-VALUE."))

(define-condition unsupported-protocol-version (mqtt-protocol-violation)
  ((level :initarg :level :reader unsupported-protocol-level))
  (:default-initargs :reason-code #x84))

(defun malformed (control &rest args)
  (error 'malformed-packet :message (apply #'format nil control args)))

(defun protocol-violation (control &rest args)
  (error 'protocol-error :message (apply #'format nil control args)))

(defun violation (reason-code control &rest args)
  (error 'mqtt-protocol-violation
         :reason-code reason-code
         :message (apply #'format nil control args)))

(define-condition reason-code-condition (mqtt-error)
  ((reason-code :initarg :reason-code :initform nil :reader condition-reason-code)
   (properties :initarg :properties :initform nil :reader condition-properties)))

(define-condition connection-refused (reason-code-condition) ()
  (:report (lambda (c s)
             (format s "MQTT connection refused: ~a (0x~2,'0x)~@[ ~a~]"
                     (reason-code-description (condition-reason-code c))
                     (condition-reason-code c)
                     (getf (condition-properties c) :reason-string)))))

(define-condition connection-lost (reason-code-condition) ()
  (:report (lambda (c s)
             (format s "MQTT connection lost~@[: ~a~]" (error-message c)))))

(define-condition disconnected-by-server (connection-lost) ()
  (:report (lambda (c s)
             (format s "MQTT server disconnected: ~a (0x~2,'0x)~@[ ~a~]"
                     (reason-code-description (condition-reason-code c))
                     (condition-reason-code c)
                     (getf (condition-properties c) :reason-string)))))

(define-condition not-connected (mqtt-error) ()
  (:report (lambda (c s)
             (declare (ignore c))
             (format s "MQTT client is not connected"))))

(define-condition mqtt-timeout (mqtt-error)
  ((operation :initarg :operation :initform nil :reader timeout-operation))
  (:report (lambda (c s)
             (format s "MQTT ~(~a~) timed out" (or (timeout-operation c) "operation")))))

(define-condition operation-failed (reason-code-condition)
  ((operation :initarg :operation :initform nil :reader failed-operation))
  (:report (lambda (c s)
             (format s "MQTT ~(~a~) failed: ~a (0x~2,'0x)~@[ ~a~]"
                     (failed-operation c)
                     (reason-code-description (condition-reason-code c))
                     (condition-reason-code c)
                     (getf (condition-properties c) :reason-string)))))

(define-condition invalid-utf8 (mqtt-error) ()
  (:documentation "A message payload is not well-formed UTF-8. Signalled by
MESSAGE-PAYLOAD-STRING with the restarts USE-REPLACEMENT-CHARACTER and
USE-VALUE."))

(define-condition invalid-publish-property (mqtt-error)
  ((name :initarg :name :reader invalid-publish-property-name))
  (:documentation "PUBLISH was given a property it may not send. Signalled with
the restart DROP-PROPERTY."))

(define-condition session-lost (mqtt-error) ()
  (:report (lambda (c s)
             (declare (ignore c))
             (format s "MQTT session state was discarded by the server before ~
                        the operation completed"))))

(define-condition packet-too-large (mqtt-error)
  ((size :initarg :size :reader packet-too-large-size)
   (limit :initarg :limit :reader packet-too-large-limit))
  (:report (lambda (c s)
             (format s "MQTT packet of ~d bytes exceeds the peer's maximum of ~d"
                     (packet-too-large-size c) (packet-too-large-limit c)))))

(define-condition tls-backend-unavailable (mqtt-error) ()
  (:report (lambda (c s)
             (format s "No TLS backend~@[ ~s~] is loaded. Load the system ~
                        \"mqtt5/cl+ssl\" or \"mqtt5/pure-tls\"."
                     (error-message c)))))

;;; Restarts. Like CL:CONTINUE, each function invokes the most recent
;;; applicable restart of its name (for CONDITION, if given) and returns NIL
;;; if there is none, so it can be passed straight to HANDLER-BIND.

(defun invoke-restart-if-present (name condition &rest args)
  (let ((restart (find-restart name condition)))
    (when restart
      (apply #'invoke-restart restart args))))

(defun accept-reason-code (&optional condition)
  "INVALID-REASON-CODE: keep the reason code as received."
  (invoke-restart-if-present 'accept-reason-code condition))

(defun use-replacement-character (&optional condition)
  "INVALID-UTF8: decode the payload with U+FFFD for each invalid byte."
  (invoke-restart-if-present 'use-replacement-character condition))

(defun continue-waiting (&optional condition seconds)
  "MQTT-TIMEOUT: keep waiting for the operation, for SECONDS more (by default
the same timeout again)."
  (invoke-restart-if-present 'continue-waiting condition seconds))

(defun downgrade-qos (&optional condition)
  "OPERATION-FAILED (0x9B) from PUBLISH: publish at the server's maximum QoS."
  (invoke-restart-if-present 'downgrade-qos condition))

(defun publish-without-retain (&optional condition)
  "OPERATION-FAILED (0x9A) from PUBLISH: publish without the retain flag."
  (invoke-restart-if-present 'publish-without-retain condition))

(defun drop-property (&optional condition)
  "INVALID-PUBLISH-PROPERTY: publish without the offending property."
  (invoke-restart-if-present 'drop-property condition))

(defun retry-connect (&optional condition)
  "Any error from CONNECT: try connecting again."
  (invoke-restart-if-present 'retry-connect condition))

(defun condition-server-reference (condition)
  "The Server Reference of a 0x9C (Use another server) or 0x9D (Server moved)
refusal or disconnect (4.11), or NIL."
  (and (typep condition 'reason-code-condition)
       (member (condition-reason-code condition) '(#x9C #x9D))
       (getf (condition-properties condition) :server-reference)))

(defun use-server-reference (&optional condition)
  "CONNECTION-REFUSED or DISCONNECTED-BY-SERVER with 0x9C or 0x9D from CONNECT:
connect to the server the Server Reference names instead."
  (invoke-restart-if-present 'use-server-reference condition
                             (condition-server-reference condition)))
