;;;; persistence.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; A broker that keeps its state across restarts.
;;;;
;;;; The broker records sessions, queued QoS 1/2 messages and retained
;;;; messages in a file store. Here it is stopped while a client's session
;;;; holds queued messages, and a second broker on the same directory carries
;;;; on where the first left off. A restart after a crash would find the same
;;;; state: a PUBACK is sent only once the message is on disk.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/persistence.lisp

(asdf:load-system "mqtt5")

(defpackage #:mqtt5/examples/persistence
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/persistence)

(defun store-directory ()
  (merge-pathnames (format nil "mqtt5-example-store-~d/" (random 1000000 (make-random-state t)))
                   (uiop:temporary-directory)))

(defmacro with-stored-broker ((var directory) &body body)
  `(mqtt5:with-broker (,var :listeners '((:host "127.0.0.1" :port 0))
                            ;; :SYNC :ACK (the default) fsyncs before each
                            ;; acknowledgement; concurrent ones share an fsync.
                            :store (mqtt5:make-file-store ,directory :sync :ack)
                            :on-store-error (lambda (condition)
                                              (format t "store failed: ~a~%" condition)))
     ,@body))

(defun make-worker (port)
  ;; A session that outlives its connection is what the store keeps.
  (mqtt5:make-client :host "127.0.0.1" :port port :client-id "worker"
                     :clean-start nil :session-expiry-interval 86400))

(defun run ()
  (let ((directory (store-directory)))
    (unwind-protect
         (progn
           ;; First run: the worker subscribes and leaves; jobs queue for it.
           (with-stored-broker (broker directory)
             (let ((port (mqtt5:broker-listener-port broker)))
               (let ((worker (make-worker port)))
                 (mqtt5:connect worker)
                 (mqtt5:subscribe worker "jobs/#" :qos 1)
                 (mqtt5:disconnect worker))
               (mqtt5:with-client (boss :host "127.0.0.1" :port port :client-id "boss")
                 (dolist (job '("build" "test" "deploy"))
                   ;; Returns once the broker has the job on disk.
                   (mqtt5:publish boss (format nil "jobs/~a" job) job :qos 1))
                 (mqtt5:publish boss "config/version" "1.4.2" :qos 1 :retain t))
               (format t "first broker: ~d queued message(s) when stopped~%"
                       (getf (mqtt5:broker-stats broker) :queued-messages))))

           ;; Second run, a new broker on the same directory.
           (with-stored-broker (broker directory)
             (let ((port (mqtt5:broker-listener-port broker)))
               (format t "second broker: sessions ~s, retained ~{~a~^, ~}~%"
                       (mqtt5:broker-session-ids broker)
                       (mapcar (lambda (m) (format nil "~a = ~a" (mqtt5:message-topic m)
                                                   (mqtt5:message-payload-string m)))
                               (mqtt5:broker-retained-messages broker)))
               (let ((worker (make-worker port)))
                 (mqtt5:connect worker)
                 (format t "worker session ~:[is new~;was resumed~]~%"
                         (mqtt5:client-session-present worker))
                 (loop for m = (mqtt5:receive-message worker :timeout 1)
                       while m
                       do (format t "worker got job: ~a~%" (mqtt5:message-payload-string m)))
                 (mqtt5:disconnect worker)))))
      (uiop:delete-directory-tree directory :validate t :if-does-not-exist :ignore))))

(run)
