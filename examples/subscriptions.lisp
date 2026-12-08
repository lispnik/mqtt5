;;;; subscriptions.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Subscription options: an :ON-MESSAGE handler, retained messages and
;;;; retain handling, No Local, subscription identifiers, and shared
;;;; subscriptions.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/subscriptions.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/subscriptions
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/subscriptions)

(defun drain (client &key (timeout 0.5))
  "Collect messages until none arrives for TIMEOUT seconds."
  (loop for m = (mqtt5:receive-message client :timeout timeout)
        while m collect m))

(defun show (label messages)
  (format t "~a:~%" label)
  (dolist (m messages)
    (format t "  ~a = ~a~:[~; [retained]~]~@[ ids ~a~]~%"
            (mqtt5:message-topic m)
            (mqtt5:message-payload-string m)
            (mqtt5:message-retain m)
            (mqtt5:message-property m :subscription-identifiers))))

(defun handler-demo (port)
  ;; With :ON-MESSAGE, messages go to the handler on the client's delivery
  ;; thread instead of the RECEIVE-MESSAGE queue. The acknowledgement is sent
  ;; after the handler returns.
  (let ((seen '())
        (lock (bt:make-lock)))
    (mqtt5:with-client (c :host "127.0.0.1" :port port :client-id "handler"
                          :on-message (lambda (client message)
                                        (declare (ignore client))
                                        (bt:with-lock-held (lock)
                                          (push (mqtt5:message-payload-string message)
                                                seen))))
      (mqtt5:subscribe c "events/#" :qos 1)
      (dotimes (i 3)
        (mqtt5:publish c "events/tick" (format nil "tick ~d" i) :qos 1))
      (sleep 0.5))
    (format t "handler saw: ~{~a~^, ~}~%" (reverse seen))))

(defun retained-demo (port)
  (mqtt5:with-client (pub :host "127.0.0.1" :port port :client-id "publisher")
    ;; The broker keeps the last retained message per topic and hands it to
    ;; new subscribers.
    (mqtt5:publish pub "status/pump" "running" :qos 1 :retain t)

    (mqtt5:with-client (sub :host "127.0.0.1" :port port :client-id "subscriber")
      ;; Several filters in one SUBSCRIBE, each with its own options. The
      ;; subscription identifier comes back on every matching message.
      (multiple-value-bind (codes properties)
          (mqtt5:subscribe sub '(("status/#" :qos 1)
                                 ;; retain-handling 2: do not send retained
                                 ;; messages when subscribing.
                                 ("status/pump" :qos 1 :retain-handling 2))
                           :subscription-identifier 7)
        (declare (ignore properties))
        (format t "granted: ~a~%" codes))
      (show "on subscribing (one copy, both subscriptions matched)" (drain sub))

      (mqtt5:publish pub "status/pump" "stopped" :qos 1 :retain t)
      (show "live update" (drain sub)))

    ;; An empty retained payload clears the retained message.
    (mqtt5:publish pub "status/pump" nil :qos 1 :retain t)))

(defun no-local-demo (port)
  ;; No Local: the broker does not echo a client's own publishes back to it.
  (mqtt5:with-client (c :host "127.0.0.1" :port port :client-id "chatter")
    (mqtt5:subscribe c '("chat/room" :qos 1 :no-local t))
    (mqtt5:publish c "chat/room" "my own message" :qos 1)
    (format t "no-local: received ~d of my own messages~%" (length (drain c)))))

(defun shared-demo (port)
  ;; Clients subscribed to $share/<group>/<filter> split the matching
  ;; messages between them instead of each getting a copy.
  (mqtt5:with-client (a :host "127.0.0.1" :port port :client-id "worker-a")
    (mqtt5:with-client (b :host "127.0.0.1" :port port :client-id "worker-b")
      (mqtt5:subscribe a "$share/workers/jobs" :qos 1)
      (mqtt5:subscribe b "$share/workers/jobs" :qos 1)
      (mqtt5:with-client (pub :host "127.0.0.1" :port port :client-id "dispatcher")
        (dotimes (i 6)
          (mqtt5:publish pub "jobs" (format nil "job ~d" i) :qos 1)))
      (format t "worker-a: ~{~a~^, ~}~%"
              (mapcar #'mqtt5:message-payload-string (drain a)))
      (format t "worker-b: ~{~a~^, ~}~%"
              (mapcar #'mqtt5:message-payload-string (drain b))))))

(defun run ()
  (mqtt5:with-broker (broker :listeners '((:host "127.0.0.1" :port 0)))
    (let ((port (mqtt5:broker-listener-port broker)))
      (handler-demo port)
      (retained-demo port)
      (no-local-demo port)
      (shared-demo port))))

(run)
