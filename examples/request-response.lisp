;;;; request-response.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Request/response (MQTT v5 section 4.10).
;;;;
;;;; The requester publishes with a response topic and correlation data. The
;;;; responder publishes its answer to that topic and copies the correlation
;;;; data, which is how the requester matches answers to requests.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/request-response.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/request-response
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/request-response)

(defun serve (client message)
  "An :ON-MESSAGE handler that answers requests on svc/upcase."
  (let ((response-topic (mqtt5:message-property message :response-topic)))
    (when response-topic
      ;; The handler runs on the client's delivery thread, so it does not wait
      ;; for the acknowledgement of its own publish.
      (mqtt5:publish client response-topic
                     (string-upcase (mqtt5:message-payload-string message))
                     :qos 1 :wait nil
                     :properties (list :correlation-data
                                       (mqtt5:message-property message
                                                               :correlation-data))))))

(defun run ()
  ;; :RESPONSE-INFORMATION is a topic prefix the broker offers to clients
  ;; that ask for one; REQUEST builds its response topic from it.
  (mqtt5:with-broker (broker :listeners '((:host "127.0.0.1" :port 0))
                             :response-information "replies")
    (let ((port (mqtt5:broker-listener-port broker)))
      (mqtt5:with-client (service :host "127.0.0.1" :port port :client-id "service"
                                  :on-message #'serve)
        (mqtt5:subscribe service "svc/upcase" :qos 1)

        (mqtt5:with-client (caller :host "127.0.0.1" :port port :client-id "caller"
                                   :request-response-information t)
          ;; REQUEST subscribes to the response topic on first use, publishes,
          ;; and blocks until the matching response arrives.
          (dolist (text '("hello" "request and response"))
            (let ((response (mqtt5:request caller "svc/upcase" text :timeout 5)))
              (format t "~s -> ~s (on ~a)~%"
                      text
                      (mqtt5:message-payload-string response)
                      (mqtt5:message-topic response))))

          ;; Nobody serves this topic, so the request times out.
          (handler-case (mqtt5:request caller "svc/missing" "anyone?" :timeout 1)
            (mqtt5:mqtt-error (e)
              (format t "svc/missing: ~a~%" e))))))))

(run)
