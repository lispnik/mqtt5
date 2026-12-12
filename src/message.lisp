;;;; message.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Application messages as seen by users of the client and broker APIs.

(in-package #:mqtt5)

(defstruct (message (:constructor %make-message))
  (topic "" :type string)
  (payload +empty-octets+ :type octets)
  (qos 0 :type (integer 0 2))
  (retain nil)
  (dup nil)
  (properties nil))

(defun make-message (&key (topic "") payload (qos 0) retain dup properties)
  "PAYLOAD may be an octet vector, a string (encoded as UTF-8) or NIL."
  (%make-message :topic topic :payload (payload-octets payload) :qos qos
                 :retain (and retain t) :dup (and dup t) :properties properties))

(defmethod print-object ((m message) stream)
  (print-unreadable-object (m stream :type t)
    (format stream "~s qos=~d~:[~; retain~] ~d bytes"
            (message-topic m) (message-qos m) (message-retain m)
            (length (message-payload m)))))

(defun message-payload-string (message)
  "The payload decoded as UTF-8. Signals INVALID-UTF8 if it is not well formed,
with the restarts USE-REPLACEMENT-CHARACTER and USE-VALUE."
  (let ((payload (message-payload message)))
    (restart-case
        (utf8-decode payload
                     :error-function (lambda (control &rest args)
                                       (error 'invalid-utf8
                                              :message (apply #'format nil control args))))
      (use-replacement-character ()
        :report "Decode the payload with U+FFFD in place of invalid bytes."
        (utf8-decode payload :replacement (code-char #xFFFD)))
      (use-value (string)
        :report "Return a string instead."
        :interactive (lambda ()
                       (format *query-io* "String: ")
                       (finish-output *query-io*)
                       (list (read-line *query-io*)))
        string))))

(defun message-property (message name)
  (getf (message-properties message) name))

(defun message-user-properties (message)
  (getf (message-properties message) :user-properties))

(defun message-from-publish (packet)
  (%make-message :topic (packet-topic packet)
                 :payload (ensure-octets (packet-payload packet))
                 :qos (packet-qos packet)
                 :retain (packet-retain packet)
                 :dup (packet-dup packet)
                 :properties (plist-remove (packet-properties packet) :topic-alias)))
