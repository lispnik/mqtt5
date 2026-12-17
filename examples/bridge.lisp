;;;; bridge.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Two brokers joined by a bridge: a site broker forwards its sensor
;;;; readings to a headquarters broker under site1/, and receives the commands
;;;; headquarters publishes for it.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/bridge.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/bridge
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/bridge)

(defun log-bridge-events (level control &rest args)
  "Print only the bridge's own log lines, which report its connections."
  (when (eql 0 (search "bridge " control))
    (format t "[~(~a~)] ~?~%" level control args)))

(defun run ()
  ;; Set globally rather than bound: the bridge logs from its own threads.
  (setf mqtt5:*log-function* #'log-bridge-events)
  (unwind-protect
    (mqtt5:with-broker (hq :listeners '((:host "127.0.0.1" :port 0)))
      (let ((hq-port (mqtt5:broker-listener-port hq)))
        (mqtt5:with-broker
            (site :listeners '((:host "127.0.0.1" :port 0))
                  :bridges
                  (list (list "hq"
                              :host "127.0.0.1" :port hq-port
                              :client-id "site1-bridge"
                              :topics
                              '(;; sensors/# here is site1/sensors/# at hq.
                                ("sensors/#" :direction :out :qos 1 :remote-prefix "site1/")
                                ;; site1/commands/# at hq is commands/# here.
                                ("commands/#" :direction :in :qos 1 :remote-prefix "site1/")))))
          (let ((site-port (mqtt5:broker-listener-port site))
                (bridge (mqtt5:broker-bridge site "hq")))
            ;; The bridge connects in the background.
            (loop repeat 250 until (eq (mqtt5:bridge-state bridge) :connected)
                  do (sleep 0.02))
            (sleep 0.2)                 ; and subscribes at hq
            (format t "bridge state: ~a~%" (mqtt5:bridge-state bridge))

            (mqtt5:with-client (dashboard :host "127.0.0.1" :port hq-port
                                          :client-id "dashboard")
              (mqtt5:subscribe dashboard "site1/sensors/#" :qos 1)

              (mqtt5:with-client (sensor :host "127.0.0.1" :port site-port
                                         :client-id "thermometer")
                (mqtt5:subscribe sensor "commands/#" :qos 1)
                ;; A reading published at the site arrives at hq, renamed.
                (mqtt5:publish sensor "sensors/temperature" "21.5" :qos 1
                               :properties '(:content-type "text/plain"))
                (let ((m (mqtt5:receive-message dashboard :timeout 5)))
                  (format t "hq received ~a = ~a (~a)~%"
                          (mqtt5:message-topic m) (mqtt5:message-payload-string m)
                          (mqtt5:message-property m :content-type)))

                ;; A command published at hq arrives at the site.
                (mqtt5:publish dashboard "site1/commands/fan" "on" :qos 1)
                (let ((m (mqtt5:receive-message sensor :timeout 5)))
                  (format t "site received ~a = ~a~%"
                          (mqtt5:message-topic m) (mqtt5:message-payload-string m)))))

            (let ((status (mqtt5:bridge-status bridge)))
              (format t "bridge ~a: ~a, ~d out, ~d in~%"
                      (getf status :name) (getf status :state)
                      (getf status :messages-out) (getf status :messages-in)))))))
    (setf mqtt5:*log-function* nil)))

(run)
