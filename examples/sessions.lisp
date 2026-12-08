;;;; sessions.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Persistent sessions and will messages.
;;;;
;;;; A client that connects with :CLEAN-START NIL and a session expiry
;;;; interval keeps its subscriptions at the broker while it is away, and
;;;; QoS 1/2 messages queue for it. A will message is published by the broker
;;;; on the client's behalf when the client goes away abnormally.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/sessions.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/sessions
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/sessions)

(defun make-plant-client (port)
  (mqtt5:make-client
   :host "127.0.0.1" :port port
   :client-id "plant-7"
   ;; Resume the session if the broker still has it, and keep it for an hour
   ;; after each disconnect.
   :clean-start nil :session-expiry-interval 3600
   ;; For long-running clients: reconnect with backoff after an unexpected
   ;; disconnect. QoS 1/2 publishes made meanwhile are queued and sent after
   ;; the reconnect. Not exercised below; the example disconnects on purpose.
   :auto-reconnect t :reconnect-delay 1 :max-reconnect-delay 30
   :will '(:topic "plants/7/status" :payload "offline" :qos 1 :retain t)
   :on-connect (lambda (client session-present)
                 (declare (ignore client))
                 (format t "plant-7 connected, session ~:[is new~;was resumed~]~%"
                         session-present))))

(defun run ()
  (mqtt5:with-broker (broker :listeners '((:host "127.0.0.1" :port 0)))
    (let* ((port (mqtt5:broker-listener-port broker))
           (plant (make-plant-client port)))
      (mqtt5:with-client (monitor :host "127.0.0.1" :port port :client-id "monitor")
        (mqtt5:subscribe monitor "plants/+/status" :qos 1)

        ;; First connection: a new session. Subscribe, then leave normally.
        ;; A normal DISCONNECT discards the will.
        (mqtt5:connect plant)
        (mqtt5:subscribe plant "plants/7/commands" :qos 1)
        (mqtt5:disconnect plant)
        (format t "sessions held by the broker: ~d (monitor, and plant-7 while away)~%"
                (mqtt5:broker-session-count broker))

        ;; While the plant is away, commands at QoS 1 queue in its session.
        (dolist (command '("open valve" "start pump"))
          (mqtt5:publish monitor "plants/7/commands" command :qos 1))

        ;; Second connection: the session is resumed, with no new SUBSCRIBE,
        ;; and the queued commands arrive.
        (mqtt5:connect plant)
        (loop for m = (mqtt5:receive-message plant :timeout 1)
              while m
              do (format t "plant-7 got queued command: ~a~%"
                         (mqtt5:message-payload-string m)))

        ;; Reason code #x04 is "disconnect with will message": the broker
        ;; publishes the will even though the client said goodbye.
        (mqtt5:disconnect plant :reason-code #x04)
        (let ((m (mqtt5:receive-message monitor :timeout 2)))
          (format t "monitor saw will: ~a = ~a~%"
                  (mqtt5:message-topic m) (mqtt5:message-payload-string m)))))))

(run)
