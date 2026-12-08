;;;; pubsub.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Publish and subscribe: the smallest useful client.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/pubsub.lisp
;;;;
;;;; The example starts its own broker on a free local port, so it needs no
;;;; other software. To talk to a broker you already run, delete the
;;;; WITH-BROKER form and pass its :host and :port to WITH-CLIENT.

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/pubsub
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/pubsub)

(defun run ()
  (mqtt5:with-broker (broker :listeners '((:host "127.0.0.1" :port 0)))
    (mqtt5:with-client (c :host "127.0.0.1"
                          :port (mqtt5:broker-listener-port broker)
                          :client-id "demo")
      ;; SUBSCRIBE returns the granted QoS (or a failure code) per filter.
      (format t "subscribed, granted QoS ~a~%" (mqtt5:subscribe c "sensors/#" :qos 1))

      ;; QoS 0: fire and forget. Returns NIL once the packet is written.
      (mqtt5:publish c "sensors/t1" "21.5")

      ;; QoS 1 blocks until the broker acknowledges and returns its reason
      ;; code: 0 for success, #x10 when no subscription matched.
      (let ((code (mqtt5:publish c "sensors/t2" "19.0" :qos 1
                                 :properties '(:content-type "text/plain"
                                               :user-properties (("unit" . "C"))))))
        (format t "sensors/t2 acknowledged: ~a~%" (mqtt5:reason-code-description code)))
      (let ((code (mqtt5:publish c "nobody/listens" "x" :qos 1)))
        (format t "nobody/listens acknowledged: ~a~%" (mqtt5:reason-code-description code)))

      ;; Without an :ON-MESSAGE handler, messages queue for RECEIVE-MESSAGE.
      (loop for m = (mqtt5:receive-message c :timeout 1)
            while m
            do (format t "~a: ~a~@[ ~a~]~@[ (~a)~]~%"
                       (mqtt5:message-topic m)
                       (mqtt5:message-payload-string m)
                       (cdr (assoc "unit" (mqtt5:message-user-properties m)
                                   :test #'string=))
                       (mqtt5:message-property m :content-type))))))

(run)
