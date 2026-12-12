;;;; reason-codes.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT v5 reason codes, section 2.4 of the OASIS specification.

(in-package #:mqtt5)

(defparameter +reason-codes+
  '((#x00 "Success")
    (#x01 "Granted QoS 1")
    (#x02 "Granted QoS 2")
    (#x04 "Disconnect with Will Message")
    (#x10 "No matching subscribers")
    (#x11 "No subscription existed")
    (#x18 "Continue authentication")
    (#x19 "Re-authenticate")
    (#x80 "Unspecified error")
    (#x81 "Malformed Packet")
    (#x82 "Protocol Error")
    (#x83 "Implementation specific error")
    (#x84 "Unsupported Protocol Version")
    (#x85 "Client Identifier not valid")
    (#x86 "Bad User Name or Password")
    (#x87 "Not authorized")
    (#x88 "Server unavailable")
    (#x89 "Server busy")
    (#x8A "Banned")
    (#x8B "Server shutting down")
    (#x8C "Bad authentication method")
    (#x8D "Keep Alive timeout")
    (#x8E "Session taken over")
    (#x8F "Topic Filter invalid")
    (#x90 "Topic Name invalid")
    (#x91 "Packet Identifier in use")
    (#x92 "Packet Identifier not found")
    (#x93 "Receive Maximum exceeded")
    (#x94 "Topic Alias invalid")
    (#x95 "Packet too large")
    (#x96 "Message rate too high")
    (#x97 "Quota exceeded")
    (#x98 "Administrative action")
    (#x99 "Payload format invalid")
    (#x9A "Retain not supported")
    (#x9B "QoS not supported")
    (#x9C "Use another server")
    (#x9D "Server moved")
    (#x9E "Shared Subscriptions not supported")
    (#x9F "Connection rate exceeded")
    (#xA0 "Maximum connect time")
    (#xA1 "Subscription Identifiers not supported")
    (#xA2 "Wildcard Subscriptions not supported")))

(defun reason-code-description (code)
  (if (integerp code)
      (or (second (assoc code +reason-codes+))
          (format nil "Unknown reason code"))
      "No reason code"))

(defun reason-code-error-p (code)
  "Reason codes of 0x80 and above indicate failure."
  (and (integerp code) (>= code #x80)))

(defun known-reason-code-p (code)
  (and (assoc code +reason-codes+) t))

;;; Which reason codes each packet type may carry. A sender MUST use one of
;;; these (MQTT-3.4.2-1, MQTT-3.5.2-1, MQTT-3.6.2-1, MQTT-3.7.2-1,
;;; MQTT-3.14.2-1, MQTT-3.15.2-1; sections 3.2.2.2, 3.9.3 and 3.11.3 for
;;; CONNACK, SUBACK and UNSUBACK). DISCONNECT lists the codes for both
;;; directions, since the decoder does not know which side it is on.

(defparameter +packet-reason-codes+
  '((:connack #x00 #x80 #x81 #x82 #x83 #x84 #x85 #x86 #x87 #x88 #x89 #x8A #x8C
              #x90 #x95 #x97 #x99 #x9A #x9B #x9C #x9D #x9F)
    (:puback #x00 #x10 #x80 #x83 #x87 #x90 #x91 #x97 #x99)
    (:pubrec #x00 #x10 #x80 #x83 #x87 #x90 #x91 #x97 #x99)
    (:pubrel #x00 #x92)
    (:pubcomp #x00 #x92)
    (:suback #x00 #x01 #x02 #x80 #x83 #x87 #x8F #x91 #x97 #x9E #xA1 #xA2)
    (:unsuback #x00 #x11 #x80 #x83 #x87 #x8F #x91)
    (:disconnect #x00 #x04 #x80 #x81 #x82 #x83 #x87 #x89 #x8B #x8C #x8D #x8E #x8F
                 #x90 #x93 #x94 #x95 #x96 #x97 #x98 #x99 #x9A #x9B #x9C #x9D #x9E
                 #x9F #xA0 #xA1 #xA2)
    (:auth #x00 #x18 #x19)))

(defun valid-reason-code-p (code packet-kind)
  "True if CODE is a reason code a PACKET-KIND packet may carry."
  (and (member code (rest (assoc packet-kind +packet-reason-codes+))) t))

(defun check-reason-code (code packet-kind)
  "Return CODE if PACKET-KIND may carry it. Otherwise signal INVALID-REASON-CODE,
with restarts ACCEPT-REASON-CODE (return CODE anyway) and USE-VALUE (return
another code instead)."
  (if (valid-reason-code-p code packet-kind)
      code
      (restart-case
          (error 'invalid-reason-code
                 :code code :packet-kind packet-kind
                 :message (format nil "reason code 0x~2,'0x is not valid in ~a"
                                  code packet-kind))
        (accept-reason-code ()
          :report (lambda (s) (format s "Accept reason code 0x~2,'0x as received." code))
          code)
        (use-value (new-code)
          :report "Use a different reason code."
          :interactive (lambda ()
                         (format *query-io* "Reason code: ")
                         (finish-output *query-io*)
                         (list (eval (read *query-io*))))
          new-code))))

(defun accept-reason-code (&optional condition)
  "Invoke the ACCEPT-REASON-CODE restart: keep the reason code of an
INVALID-REASON-CODE as received."
  (invoke-restart (find-restart 'accept-reason-code condition)))
