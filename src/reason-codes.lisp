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
