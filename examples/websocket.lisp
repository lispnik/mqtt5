;;;; websocket.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT over WebSocket: a broker with a plain TCP listener and a WebSocket
;;;; listener, a subscriber connected over WebSocket (as a browser would be)
;;;; with a per-subscription handler, and a publisher over TCP. Finishes with
;;;; some of the broker's statistics.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/websocket.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/websocket
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/websocket)

(defun run ()
  (mqtt5:with-broker (broker :listeners '((:host "127.0.0.1" :port 0)
                                          ;; ws://127.0.0.1:<port>/mqtt
                                          (:host "127.0.0.1" :port 0 :websocket "/mqtt")))
    (let ((tcp-port (mqtt5:broker-listener-port broker 0))
          (ws-port (mqtt5:broker-listener-port broker 1))
          (done (sb-thread:make-semaphore)))
      (format t "TCP on ~d, WebSocket on ~d~%" tcp-port ws-port)
      ;; :WEBSOCKET T requests the path /mqtt; with :TLS it would be wss.
      (mqtt5:with-client (browser :host "127.0.0.1" :port ws-port :websocket t
                                  :client-id "dashboard")
        ;; Messages on these topics go to this handler rather than to
        ;; RECEIVE-MESSAGE.
        (mqtt5:subscribe browser "plant/+/temperature" :qos 1
                         :handler (lambda (client message)
                                    (declare (ignore client))
                                    (format t "dashboard got ~a = ~a~%"
                                            (mqtt5:message-topic message)
                                            (mqtt5:message-payload-string message))
                                    (sb-thread:signal-semaphore done)))
        (mqtt5:with-client (sensor :host "127.0.0.1" :port tcp-port :client-id "sensor")
          (mqtt5:publish sensor "plant/7/temperature" "21.5" :qos 1)
          (mqtt5:publish sensor "plant/8/temperature" "19.0" :qos 1))
        (sb-thread:wait-on-semaphore done :n 2 :timeout 5))
      (let ((stats (mqtt5:broker-stats broker)))
        (format t "broker: ~d connects, ~d messages in, ~d out, ~d bytes received~%"
                (getf stats :connects) (getf stats :messages-received)
                (getf stats :messages-sent) (getf stats :bytes-received))))))

(run)
