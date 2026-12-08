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
