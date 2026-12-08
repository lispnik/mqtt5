;;;; broker.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; A broker with authentication and authorization hooks.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/broker.lisp
;;;;
;;;; To keep a broker running for other programs instead, evaluate
;;;;   (defvar *broker* (mqtt5:start-broker (make-example-broker 1883)))
;;;; at the REPL, and (mqtt5:stop-broker *broker*) when done.

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/broker
  (:use #:cl)
  (:export #:run #:make-example-broker))

(in-package #:mqtt5/examples/broker)

(defparameter *passwords* '(("alice" . "wonderland") ("bob" . "builder")))

(defun authenticate (client-id username password)
  "Return true to accept the connection. PASSWORD arrives as octets or NIL."
  (declare (ignore client-id))
  (let ((expected (cdr (assoc username *passwords* :test #'equal))))
    (and expected password
         (string= expected (mqtt5:utf8-decode password)))))

(defun authorize-publish (client-id username topic qos retain)
  "Users may publish only under users/<their name>/."
  (declare (ignore client-id qos retain))
  (let ((prefix (format nil "users/~a/" username)))
    (and (> (length topic) (length prefix))
         (string= prefix topic :end2 (length prefix)))))

(defun authorize-subscribe (client-id username filter qos)
  "Anyone may read users/#; only alice may read $SYS/#. Returning an integer
grants at most that QoS."
  (declare (ignore client-id qos))
  (cond ((mqtt5:topic-matches-p "users/#" filter) t)
        ((and (string= username "alice") (mqtt5:topic-matches-p "$SYS/#" filter)) 0)
        (t nil)))

(defun make-example-broker (port)
  (mqtt5:make-broker :listeners (list (list :host "127.0.0.1" :port port))
                     :authenticate #'authenticate
                     :authorize-publish #'authorize-publish
                     :authorize-subscribe #'authorize-subscribe
                     ;; Capabilities reported to clients in CONNACK and enforced.
                     :maximum-qos 1
                     :server-keep-alive 60))

(defun run ()
  ;; Broker events go to *LOG-FUNCTION* when it is set.
  (let* ((mqtt5:*log-function* (lambda (level control &rest args)
                                 (format t "[broker ~(~a~)] ~?~%" level control args)))
         (broker (mqtt5:start-broker (make-example-broker 0)))
         (port (mqtt5:broker-listener-port broker)))
    (unwind-protect
         (progn
           ;; Wrong password: CONNECT signals CONNECTION-REFUSED.
           (handler-case
               (mqtt5:with-client (c :host "127.0.0.1" :port port :client-id "intruder"
                                     :username "alice" :password "guess")
                 (declare (ignorable c)))
             (mqtt5:connection-refused (e)
               (format t "intruder: ~a~%" e)))

           (mqtt5:with-client (alice :host "127.0.0.1" :port port :client-id "alice-1"
                                     :username "alice" :password "wonderland")
             (format t "alice connected; server maximum QoS is ~a~%"
                     (mqtt5:client-server-property alice :maximum-qos))
             ;; One reason code per filter: granted QoS, or a failure code.
             (format t "alice subscribe codes: ~{0x~2,'0x~^ ~}~%"
                     (mqtt5:subscribe alice '(("users/#" :qos 1) ("$SYS/#" :qos 1)
                                              ("secrets/#" :qos 1))))

             (mqtt5:with-client (bob :host "127.0.0.1" :port port :client-id "bob-1"
                                     :username "bob" :password "builder")
               (mqtt5:publish bob "users/bob/status" "can we fix it?" :qos 1)
               ;; Not bob's topic: the broker answers "not authorized" and the
               ;; client signals OPERATION-FAILED.
               (handler-case (mqtt5:publish bob "users/alice/status" "forged" :qos 1)
                 (mqtt5:operation-failed (e)
                   (format t "bob: ~a~%" e))))

             ;; The broker can publish too. It returns the number of
             ;; subscriptions the message went to.
             (format t "broker-publish delivered to ~d subscription(s)~%"
                     (mqtt5:broker-publish broker "$SYS/uptime" "42"))

             (loop for m = (mqtt5:receive-message alice :timeout 1)
                   while m
                   do (format t "alice received ~a = ~a~%"
                              (mqtt5:message-topic m)
                              (mqtt5:message-payload-string m)))))
      (mqtt5:stop-broker broker))))

(run)
