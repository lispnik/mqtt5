;;;; client-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Client behaviour: reconnection, and server behaviour our own broker never
;;;; produces, scripted with a fake server.

(in-package #:mqtt5/tests)

(def-suite client :in mqtt5 :description "Client")
(in-suite client)

(test not-connected
  (let ((c (make-client :host "127.0.0.1" :port 1)))
    (signals not-connected (publish c "a" "b"))
    (signals not-connected (publish c "a" "b" :qos 1))
    (signals not-connected (subscribe c "a"))))

(test invalid-arguments
  (with-test-broker ()
    (with-test-client (c :client-id "c")
      (signals mqtt-error (publish c "a/+" "x"))
      (signals mqtt-error (publish c "a" "x" :properties '(:topic-alias 1)))
      (signals mqtt-error (subscribe c "a/#/b"))
      (signals mqtt-error (subscribe c "$share/onlyname")))))

(test connection-refused-condition
  (with-test-broker (:authenticate (constantly #x8A))
    (handler-case (progn (connect (test-client :client-id "banned")) (fail "connected"))
      (connection-refused (e)
        (is (= #x8A (condition-reason-code e)))))))

(test connect-to-closed-port
  (signals error (connect (make-client :host "127.0.0.1" :port (free-port) :connect-timeout 2))))

(test auto-reconnect-resumes-session
  (with-test-broker ()
    (let ((connects 0))
      (with-test-client (c :client-id "resilient" :auto-reconnect t :reconnect-delay 0.1
                           :session-expiry-interval 60
                           :on-connect (lambda (c sp) (declare (ignore c sp)) (incf connects)))
        (subscribe c "rc" :qos 1)
        (transport-shutdown (conn-transport (broker-conn-for *broker* "resilient")))
        (is (wait-until (lambda () (and (= connects 2) (connectedp c)))))
        (is (client-session-present c))
        (with-test-client (pub :client-id "pub")
          (publish pub "rc" "after" :qos 1))
        (is (equal '("after") (payloads (receive-all c))))))))

(test auto-reconnect-resubscribes-without-session
  (let ((port (free-port)) (connects 0))
    (flet ((start () (start-broker (make-broker :listeners `((:host "127.0.0.1" :port ,port))))))
      (let ((b1 (start)))
        (let ((c (make-client :host "127.0.0.1" :port port :client-id "phoenix"
                              :auto-reconnect t :reconnect-delay 0.1 :max-reconnect-delay 0.2
                              :on-connect (lambda (c sp) (declare (ignore c sp)) (incf connects)))))
          (connect c)
          (subscribe c "rs" :qos 1)
          (stop-broker b1)
          (let ((b2 (start)))
            (unwind-protect
                 (progn
                   (is (wait-until (lambda () (and (= connects 2) (connectedp c))) :timeout 10))
                   (is (not (client-session-present c)))
                   ;; Resubscription is asynchronous; wait for it to land.
                   (is (wait-until (lambda () (plusp (broker-session-count b2)))))
                   (sleep 0.2)
                   (let ((*port* port))
                     (with-test-client (pub :client-id "pub")
                       (is (eql 0 (publish pub "rs" "back" :qos 1)))))
                   (is (equal '("back") (payloads (receive-all c)))))
              (disconnect c)
              (stop-broker b2))))))))

(test publish-queued-while-reconnecting
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "queued" :qos 1)
      (with-test-client (c :client-id "pub" :auto-reconnect t :reconnect-delay 0.3
                           :session-expiry-interval 60)
        (transport-shutdown (conn-transport (broker-conn-for *broker* "pub")))
        (is (wait-until (lambda () (not (connectedp c))) :timeout 2))
        (let ((op (publish c "queued" "while-down" :qos 1 :wait nil)))
          (is (not (mqtt5::op-done op)))
          (is (wait-until (lambda () (mqtt5::op-done op)) :timeout 5)))
        (is (equal '("while-down") (payloads (receive-all sub))))))))

(test operation-timeout
  (with-fake-server (port s)
      (progn (fake-accept s) (loop (read-packet s)))
    (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0)))
      (connect c)
      (signals mqtt-timeout (subscribe c "x" :timeout 0.5))
      (signals mqtt-timeout (publish c "x" "y" :qos 1 :timeout 0.5))
      (disconnect c))))

(test inbound-topic-aliases
  (with-fake-server (port s)
      (progn
        (fake-accept s)
        (write-packet (make-instance 'publish-packet :topic "long/topic" :payload "1"
                                                     :properties '(:topic-alias 2)) s)
        (write-packet (make-instance 'publish-packet :topic "" :payload "2"
                                                     :properties '(:topic-alias 2)) s)
        (sleep 1))
    (let ((c (make-client :host "127.0.0.1" :port port :topic-alias-maximum 4 :keep-alive 0)))
      (connect c)
      (let ((ms (receive-all c)))
        (is (equal '("long/topic" "long/topic") (mapcar #'message-topic ms)))
        (is (equal '("1" "2") (payloads ms)))
        (is (null (message-property (first ms) :topic-alias))))
      (disconnect c))))

(test inbound-topic-alias-too-large
  (let ((reply nil))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (write-packet (make-instance 'publish-packet :topic "t" :properties '(:topic-alias 9)) s)
          (setf reply (read-packet s)))
      (let ((c (make-client :host "127.0.0.1" :port port :topic-alias-maximum 4 :keep-alive 0)))
        (connect c)
        (is (wait-until (lambda () reply)))
        (is (typep reply 'disconnect-packet))
        (is (= #x94 (packet-reason-code reply)))
        (ignore-errors (disconnect c))))))

(test client-receive-maximum-violation
  (let ((reply nil))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          ;; QoS 2 messages hold quota until PUBREL; send two with a limit of 1.
          (write-packet (make-instance 'publish-packet :topic "t" :qos 2 :id 1) s)
          (write-packet (make-instance 'publish-packet :topic "t" :qos 2 :id 2) s)
          (loop for p = (read-packet s)
                until (typep p 'disconnect-packet)
                finally (setf reply p)))
      (let ((c (make-client :host "127.0.0.1" :port port :receive-maximum 1 :keep-alive 0)))
        (connect c)
        (is (wait-until (lambda () reply)))
        (is (= #x93 (packet-reason-code reply)))
        (ignore-errors (disconnect c))))))

(test inbound-qos2-exactly-once
  (let ((acks '()))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (write-packet (make-instance 'publish-packet :topic "t" :qos 2 :id 5 :payload "x") s)
          (push (read-packet s) acks)
          (write-packet (make-instance 'publish-packet :topic "t" :qos 2 :id 5 :dup t
                                                       :payload "x") s)
          (push (read-packet s) acks)
          (write-packet (make-instance 'pubrel-packet :id 5) s)
          (push (read-packet s) acks)
          (sleep 0.5))
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0)))
        (connect c)
        (is (equal '("x") (payloads (receive-all c :timeout 1))))
        (is (equal '(pubrec-packet pubrec-packet pubcomp-packet)
                   (mapcar #'type-of (reverse acks))))
        (disconnect c)))))

(test session-present-false-fails-sent-publishes
  ;; The first server never acknowledges; the second has lost the session, so
  ;; the outstanding publish fails with SESSION-LOST (MQTT-3.2.2-5).
  (let ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                       :element-type '(unsigned-byte 8))))
    (unwind-protect
         (let* ((port (usocket:get-local-port listener))
                (server (bt:make-thread
                         (lambda ()
                           (let ((s1 (usocket:socket-accept listener)))
                             (fake-accept (usocket:socket-stream s1))
                             (read-packet (usocket:socket-stream s1)) ; the PUBLISH
                             (usocket:socket-close s1))
                           (let ((s2 (usocket:socket-accept listener)))
                             (fake-accept (usocket:socket-stream s2) :session-present nil)
                             (sleep 2)
                             (usocket:socket-close s2)))))
                (c (make-client :host "127.0.0.1" :port port :keep-alive 0
                                :session-expiry-interval 60
                                :auto-reconnect t :reconnect-delay 0.1)))
           (connect c)
           (handler-case (progn (publish c "t" "x" :qos 1 :timeout 5) (fail "publish completed"))
             (session-lost () (pass)))
           (disconnect c)
           (bt:join-thread server))
      (usocket:socket-close listener))))

(test dead-server-detected-by-keep-alive
  (let ((lost nil))
    (with-fake-server (port s)
        (progn (fake-accept s) (loop (read-packet s)))   ; never answers PINGREQ
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 1
                            :on-disconnect (lambda (c e) (declare (ignore c e)) (setf lost t)))))
        (connect c)
        (is (wait-until (lambda () lost) :timeout 4))
        (is (not (connectedp c)))
        (disconnect c)))))

(test server-disconnect-reported
  (let ((reason nil))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (write-packet (make-instance 'disconnect-packet :reason-code #x98
                                                          :properties '(:reason-string "bye"))
                        s)
          (sleep 0.5))
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0
                            :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e)))))
        (connect c)
        (is (wait-until (lambda () reason)))
        (is (typep reason 'disconnected-by-server))
        (is (= #x98 (condition-reason-code reason)))
        (is (string= "bye" (getf (condition-properties reason) :reason-string)))
        (disconnect c)))))
