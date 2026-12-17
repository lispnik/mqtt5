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

(test connect-timeout-is-not-a-read-timeout
  ;; The connect timeout bounds only connecting. An idle connection is bounded
  ;; by keep alive (3.1.2.10), so a quiet minute must not drop the client.
  (with-test-broker ()
    (with-test-client (c :client-id "idle" :connect-timeout 1 :keep-alive 60)
      (sleep 2.5)
      (is (connectedp c))
      (is (eq :done (progn (publish c "t" "x" :qos 1) :done))))))

(test with-macros-accept-declarations
  ;; Leading declarations belong to the variable WITH-BROKER and WITH-CLIENT
  ;; bind, as with LET; they must not end up evaluated as forms.
  (is (eq :ok (with-broker (b :listeners '((:host "127.0.0.1" :port 0)))
                (declare (ignorable b))
                (with-client (c :host "127.0.0.1" :port (broker-listener-port b) :client-id "decl")
                  (declare (ignorable c))
                  :ok)))))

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

;; An alias above the maximum we sent in CONNECT (MQTT-3.3.2-10, -11), or
;; any alias when we sent none (MQTT-3.1.2-27), is Topic Alias invalid; an
;; alias with no mapping on this connection is a protocol error (3.3.2.3.4).
(test inbound-topic-alias-errors
  (dolist (case '((0 1 "t" #x94) (4 3 "" #x82)))
    (destructuring-bind (max alias topic code) case
      (let ((reply nil))
        (with-fake-server (port s)
            (progn
              (fake-accept s)
              (write-packet (make-instance 'publish-packet :topic topic
                                                           :properties (list :topic-alias alias))
                            s)
              (setf reply (read-packet s)))
          (let ((c (make-client :host "127.0.0.1" :port port :topic-alias-maximum max
                                :keep-alive 0)))
            (connect c)
            (is (wait-until (lambda () reply)))
            (is (typep reply 'disconnect-packet))
            (is (eql code (and (typep reply 'disconnect-packet) (packet-reason-code reply))))
            (ignore-errors (disconnect c))))))))

(test inbound-topic-aliases-reset-on-reconnect
  ;; A mapping from the previous connection is not carried forward
  ;; (MQTT-3.3.2-7): an alias-only PUBLISH on the new one is a protocol error.
  (let ((reply nil))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (write-packet (make-instance 'publish-packet :topic "long/topic" :payload "1"
                                                       :properties '(:topic-alias 1))
                        s)
          (setf reply (read-packet s)))
      (let ((c (make-client :host "127.0.0.1" :port port :topic-alias-maximum 4 :keep-alive 0)))
        (connect c)
        (is (equal "long/topic" (message-topic (receive-message c :timeout 2))))
        (disconnect c)))
    (is (typep reply 'disconnect-packet))
    (setf reply nil)
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (write-packet (make-instance 'publish-packet :topic "" :payload "2"
                                                       :properties '(:topic-alias 1))
                        s)
          (setf reply (read-packet s)))
      (let ((c (make-client :host "127.0.0.1" :port port :topic-alias-maximum 4 :keep-alive 0)))
        (connect c)
        (is (wait-until (lambda () reply)))
        (is (eql #x82 (and (typep reply 'disconnect-packet) (packet-reason-code reply))))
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

;;; Restarts

(test payload-invalid-utf8-restarts
  ;; "a", a stray 0xFF, "b", then a truncated three-byte sequence.
  (let ((m (make-message :topic "t" :payload (octets #x61 #xFF #x62 #xE2 #x82)))
        (r (code-char #xFFFD)))
    (signals invalid-utf8 (message-payload-string m))
    ;; The truncated sequence E2 82 is one maximal subpart: one U+FFFD.
    (is (string= (coerce (list #\a r #\b r) 'string)
                 (handler-bind ((invalid-utf8 #'use-replacement-character))
                   (message-payload-string m))))
    (is (string= "?" (handler-bind ((invalid-utf8 (lambda (c) (use-value "?" c))))
                       (message-payload-string m))))
    ;; Maximal subparts (Unicode chapter 3): a truncated sequence is one
    ;; replacement, but bytes no well-formed sequence could continue with (an
    ;; encoded surrogate, an overlong form, a code point past U+10FFFF) each
    ;; get their own.
    (flet ((decode (&rest bytes) (utf8-decode (apply #'octets bytes) :replacement r))
           (str (&rest chars) (coerce chars 'string)))
      (is (string= (str r #\A) (decode #xE2 #x82 #x41)))
      (is (string= (str r) (decode #xF0 #x9F #x98)))
      (is (string= (str r #\A) (decode #xF0 #x9F #x98 #x41)))
      (is (string= (str r r r) (decode #xED #xA0 #x80)))
      (is (string= (str r r) (decode #xC0 #xAF)))
      (is (string= (str r r r r) (decode #xF4 #x90 #x80 #x80)))
      (is (string= (str r r #\A) (decode #xE0 #x80 #x41))))
    (is (string= "héllo" (utf8-decode (utf8-encode "héllo") :replacement r)))
    (is (string= "ok" (message-payload-string (make-message :topic "t" :payload "ok"))))))

(test continue-waiting-restart
  ;; The PUBACK arrives after the timeout; CONTINUE-WAITING still gets it.
  (with-fake-server (port s)
      (progn (fake-accept s)
             (let ((p (read-packet s)))
               (sleep 1)
               (write-packet (make-instance 'puback-packet :id (packet-id p)) s))
             (loop (read-packet s)))
    (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0))
          (timeouts 0))
      (connect c)
      (is (eql 0 (handler-bind ((mqtt-timeout (lambda (e)
                                                (incf timeouts)
                                                (continue-waiting e 3))))
                   (publish c "x" "y" :qos 1 :timeout 0.3))))
      (is (= 1 timeouts))
      (disconnect c))))

(test continue-waiting-request
  ;; A slow responder: the request times out, and waiting on still matches
  ;; the late response to the request.
  (with-test-broker ()
    (with-test-client (svc :client-id "slow-service"
                           :on-message (lambda (c m)
                                         (sleep 1)
                                         (publish c (message-property m :response-topic) "late"
                                                  :qos 1 :wait nil
                                                  :properties (list :correlation-data
                                                                    (message-property
                                                                     m :correlation-data)))))
      (subscribe svc "svc/slow" :qos 1)
      (with-test-client (c :client-id "patient")
        (let ((reply (handler-bind ((mqtt-timeout (lambda (e) (continue-waiting e 5))))
                       (request c "svc/slow" "hi" :timeout 0.3))))
          (is (string= "late" (message-payload-string reply))))))))

(test publish-limit-restarts
  (with-test-broker (:maximum-qos 1 :retain-available nil)
    (with-test-client (c :client-id "limited")
      (subscribe c "t" :qos 1)
      (signals operation-failed (publish c "t" "x" :qos 2))
      (signals operation-failed (publish c "t" "x" :retain t))
      ;; DOWNGRADE-QOS publishes at the server's maximum QoS 1.
      (handler-bind ((operation-failed #'downgrade-qos))
        (publish c "t" "downgraded" :qos 2))
      (let ((m (receive-message c :timeout 5)))
        (is (string= "downgraded" (message-payload-string m)))
        (is (= 1 (message-qos m))))
      ;; PUBLISH-WITHOUT-RETAIN drops the flag.
      (handler-bind ((operation-failed #'publish-without-retain))
        (publish c "t" "unretained" :qos 1 :retain t))
      (let ((m (receive-message c :timeout 5)))
        (is (string= "unretained" (message-payload-string m)))
        (is (not (message-retain m))))
      (is (= 0 (broker-retained-count *broker*))))))

(test drop-property-restart
  ;; Republishing a received message's properties: its subscription
  ;; identifiers are the protocol's to set (3.3.4).
  (with-test-broker ()
    (with-test-client (c :client-id "forwarder")
      (subscribe c "in" :qos 1 :subscription-identifier 7)
      (subscribe c "out" :qos 1)
      (publish c "in" "x" :qos 1 :properties '(:content-type "text/plain"))
      (let* ((m (receive-message c :timeout 5))
             (props (message-properties m)))
        (is (equal '(7) (getf props :subscription-identifiers)))
        (handler-case (publish c "out" "x" :qos 1 :properties props)
          (invalid-publish-property (e)
            (is (eq :subscription-identifiers (invalid-publish-property-name e)))))
        (handler-bind ((invalid-publish-property #'drop-property))
          (publish c "out" "forwarded" :qos 1 :properties props))
        (let ((f (receive-message c :timeout 5)))
          (is (string= "out" (message-topic f)))
          (is (string= "forwarded" (message-payload-string f)))
          (is (string= "text/plain" (message-property f :content-type)))
          (is (null (message-property f :subscription-identifiers))))))))

(test retry-connect-restart
  ;; Nothing listens at first; the handler starts a broker and retries.
  (let* ((port (free-port))
         (c (make-client :host "127.0.0.1" :port port :client-id "retrier" :connect-timeout 2))
         (broker nil)
         (failures 0))
    (unwind-protect
         (handler-bind ((error (lambda (e)
                                 (incf failures)
                                 (unless broker
                                   (setf broker (make-broker
                                                 :listeners `((:host "127.0.0.1" :port ,port))))
                                   (start-broker broker))
                                 (retry-connect e))))
           (connect c)
           (is (connectedp c))
           (is (= 1 failures)))
      (ignore-errors (disconnect c))
      (when broker (stop-broker broker)))))

(test use-server-reference-restart
  (with-test-broker ()
    ;; A server that says "use another server" (0x9C) and names our broker.
    (let ((reference (format nil "127.0.0.1:~d" *port*)))
      (with-fake-server (port s)
          (fake-accept s :reason-code #x9C :properties (list :server-reference reference))
        (let ((c (make-client :host "127.0.0.1" :port port :client-id "redirected" :keep-alive 0)))
          (handler-bind ((connection-refused #'use-server-reference))
            (connect c))
          (is (connectedp c))
          (is (eql 1 (broker-session-count *broker*)))
          (disconnect c)))))
  ;; Without a Server Reference the restart is not offered.
  (with-test-broker (:authenticate (constantly #x87))
    (handler-case
        (handler-bind ((connection-refused
                         (lambda (e)
                           (is (null (find-restart 'use-server-reference e)))
                           (is (find-restart 'retry-connect e)))))
          (connect (test-client :client-id "refused")))
      (connection-refused () nil))))

(test parse-server-reference
  (flet ((p (s) (multiple-value-list (parse-server-reference s))))
    (is (equal '("broker" nil) (p "broker")))
    (is (equal '("broker" 1884) (p "broker:1884")))
    (is (equal '("::1" 1885) (p "[::1]:1885")))
    (is (equal '("::1" nil) (p "[::1]")))
    (is (equal '("::1" nil) (p "::1")))
    (is (equal '("a" 1) (p "a:1 b:2")))
    (dolist (bad '("host:port" "" "host:" "host:80abc" "host:-1" "host:0" "host:70000"
                   "[::1]x" "[]:1883" ":1883"))
      (signals mqtt-error (p bad) "~s" bad))))

(test server-reference-loops
  ;; A refers to B and B back to A: we follow one redirect, then the restart
  ;; is no longer offered and the refusal propagates.
  (let ((b-port nil) (redirects 0))
    (with-fake-server (a s)
        (progn (read-packet s)
               (loop until b-port do (sleep 0.01))
               (write-packet (make-instance 'connack-packet
                                            :reason-code #x9D
                                            :properties (list :server-reference
                                                              (format nil "127.0.0.1:~d" b-port)))
                             s))
      (with-fake-server (b s)
          (fake-accept s :reason-code #x9D
                         :properties (list :server-reference (format nil "127.0.0.1:~d" a)))
        (setf b-port b)
        (let ((c (make-client :host "127.0.0.1" :port a :client-id "bounced" :keep-alive 0)))
          (signals connection-refused
            (handler-bind ((connection-refused (lambda (e)
                                                 (when (find-restart 'use-server-reference e)
                                                   (incf redirects))
                                                 (use-server-reference e))))
              (connect c)))
          (is (= 1 redirects))))))
  ;; A server that refers to itself gets no redirect at all.
  (with-fake-server (port s)
      (fake-accept s :reason-code #x9C
                     :properties (list :server-reference (format nil "127.0.0.1:~d" port)))
    (let ((c (make-client :host "127.0.0.1" :port port :client-id "self" :keep-alive 0)))
      (handler-case
          (handler-bind ((connection-refused
                           (lambda (e) (is (null (find-restart 'use-server-reference e))))))
            (connect c))
        (connection-refused () nil)))))

(test server-reference-without-port
  ;; A reference with no port means the default port, not the one we used.
  (with-fake-server (port s)
      (fake-accept s :reason-code #x9C :properties '(:server-reference "127.0.0.1"))
    (let ((c (make-client :host "127.0.0.1" :port port :client-id "portless"
                          :keep-alive 0 :connect-timeout 2))
          (redirected nil))
      (handler-case
          (handler-bind ((connection-refused (lambda (e)
                                               (unless redirected
                                                 (setf redirected t)
                                                 (use-server-reference e)))))
            (connect c))
        (error () nil))
      (is-true redirected)
      (is (= 1883 (client-effective-port c)))
      (ignore-errors (disconnect c)))))

(test reauthenticate-after-timeout
  ;; The server holds back its answer to AUTH 0x19. A call that times out
  ;; leaves the exchange outstanding; the next call waits for it (sending no
  ;; second AUTH) instead of failing with "already in progress".
  (let ((auths 0) (release nil))
    (with-fake-server (port s)
        (progn (fake-accept s :properties '(:authentication-method "M"))
               (loop for p = (read-packet s)
                     while p
                     do (when (typep p 'auth-packet)
                          (incf auths)
                          (loop until release do (sleep 0.01))
                          (write-packet (make-instance 'auth-packet
                                                       :properties '(:authentication-method "M"))
                                        s))))
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0
                            :authentication-method "M"
                            :auth-handler (lambda (&rest args) (declare (ignore args)) nil))))
        (connect c)
        (signals mqtt-timeout (reauthenticate c :timeout 0.3))
        (signals mqtt-timeout (reauthenticate c :timeout 0.3))
        (bt:make-thread (lambda () (sleep 0.3) (setf release t)))
        (is (equal "M" (getf (reauthenticate c :timeout 5) :authentication-method)))
        (is (= 1 auths))
        ;; With the exchange finished, the next call starts a new one.
        (is (equal "M" (getf (reauthenticate c :timeout 5) :authentication-method)))
        (is (= 2 auths))
        (disconnect c)))))

;;; Backpressure and reconnection

(test receive-message-acknowledges
  ;; Without ON-MESSAGE, a QoS 1 message is acknowledged only when the
  ;; application takes it, so the server's flow control (4.9) applies.
  (let ((got '()) (lock (bt:make-lock)))
    (with-fake-server (port s)
        (progn
          (fake-accept s)
          (dolist (id '(1 2))
            (write-packet (make-instance 'publish-packet :topic "t" :qos 1 :id id
                                                         :payload (princ-to-string id))
                          s))
          (loop (let ((p (read-packet s)))
                  (bt:with-lock-held (lock) (push p got)))))
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0)))
        (connect c)
        (sleep 0.5)
        (is (null got) "acknowledged before the application took the message")
        (is (equal "1" (message-payload-string (receive-message c :timeout 5))))
        (is (wait-until (lambda () (bt:with-lock-held (lock) got))))
        (is (equal '(1) (mapcar #'packet-id got)))
        (is (equal "2" (message-payload-string (receive-message c :timeout 5))))
        (is (wait-until (lambda () (bt:with-lock-held (lock) (= 2 (length got))))))
        (is (equal '(1 2) (mapcar #'packet-id (reverse got))))
        (is (every (lambda (p) (typep p 'puback-packet)) got))
        (disconnect c)))))

(test receive-queue-qos0-limit
  (with-fake-server (port s)
      (progn
        (fake-accept s)
        (dotimes (i 6)
          (write-packet (make-instance 'publish-packet :topic "t"
                                                       :payload (princ-to-string i))
                        s))
        (sleep 2))
    (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0 :max-queued-messages 3)))
      (connect c)
      (sleep 0.5)
      (is (equal '("0" "1" "2") (payloads (receive-all c))))
      (disconnect c))))

(test reconnect-gives-up-on-final-refusal
  (let ((connects 0) (reasons '()) (lock (bt:make-lock)))
    (with-test-broker (:authenticate (lambda (id user pass)
                                       (declare (ignore id user pass))
                                       (bt:with-lock-held (lock) (= 1 (incf connects)))))
      (let ((c (test-client :client-id "refused" :auto-reconnect t :reconnect-delay 0.1
                            :on-disconnect (lambda (c e)
                                             (declare (ignore c))
                                             (bt:with-lock-held (lock) (push e reasons))))))
        (connect c)
        (broker-disconnect-client *broker* "refused" :reason-code #x8B)
        (is (wait-until (lambda () (bt:with-lock-held (lock) (= 2 (length reasons))))))
        (destructuring-bind (lost refused) (reverse reasons)
          (is (typep lost 'disconnected-by-server))
          (is (typep refused 'connection-refused))
          (is (eql #x86 (condition-reason-code refused))))
        (sleep 0.5)
        (is (= 2 connects) "kept reconnecting after a final refusal")
        (signals not-connected (publish c "t" "x"))
        (signals not-connected (subscribe c "t"))
        (disconnect c)))))

(test reconnect-follows-server-reference
  ;; A DISCONNECT with 0x9C and a Server Reference (4.11) moves the client at
  ;; once, without the reconnect delay.
  (with-test-broker ()
    (let ((reference (format nil "127.0.0.1:~d" *port*)))
      (with-fake-server (port s)
          (progn
            (fake-accept s)
            (write-packet (make-instance 'disconnect-packet :reason-code #x9C
                                                            :properties (list :server-reference
                                                                              reference))
                          s)
            (sleep 1))
        (let ((c (make-client :host "127.0.0.1" :port port :client-id "moved" :keep-alive 0
                              :auto-reconnect t :reconnect-delay 30)))
          (connect c)
          (is (wait-until (lambda () (broker-conn-for *broker* "moved")) :timeout 5))
          (is (wait-until (lambda () (connectedp c))))
          (is (= *port* (client-effective-port c)))
          (disconnect c))))))

(test reconnecting-client-queues-and-waits
  (with-test-broker ()
    (with-test-client (w :client-id "watcher")
      (subscribe w "q")
      (with-test-client (c :client-id "flaky" :auto-reconnect t :reconnect-delay 1)
        (kill-connection c)
        (is (wait-until (lambda () (not (connectedp c)))))
        ;; QoS 0 is held for the new connection; SUBSCRIBE waits for it.
        (is (null (publish c "q" "queued")))
        (is (equal '(0) (subscribe c "z" :timeout 10)))
        (is (connectedp c))
        (is (equal '("queued") (payloads (receive-all w))))))))

(test write-timeout-detects-stalled-server
  ;; A server that stops reading blocks the client's sends, and with them the
  ;; client lock and keep alive; the write timeout turns it into a lost
  ;; connection.
  (let ((reason nil))
    (with-fake-server (port s)
        (progn (fake-accept s) (sleep 15))
      (let ((c (make-client :host "127.0.0.1" :port port :keep-alive 0 :write-timeout 1
                            :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e))))
            (payload (make-array 65536 :element-type '(unsigned-byte 8))))
        (connect c)
        (let ((start (get-internal-real-time)))
          (signals connection-lost (loop repeat 10000 do (publish c "t" payload)))
          (is (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 8)))
        (is (wait-until (lambda () (and reason (not (connectedp c))))))
        (is (typep reason 'connection-lost))
        (is (search "no write progress" (princ-to-string reason)))
        (disconnect c)))))

;;; Per-subscription handlers

(defmacro with-collector ((name) &body body)
  "Bind NAME to a handler that collects payloads into (NAME-PAYLOADS)."
  (let ((items (gensym)) (lock (gensym)))
    `(let ((,items '()) (,lock (bt:make-lock)))
       (flet ((,name (client message)
                (declare (ignore client))
                (bt:with-lock-held (,lock)
                  (push (message-payload-string message) ,items)))
              (,(intern (format nil "~a-PAYLOADS" name)) ()
                (bt:with-lock-held (,lock) (reverse ,items))))
         ,@body))))

(test subscription-handlers
  (with-test-broker ()
    (with-collector (a)
      (with-collector (b)
        (with-test-client (c :client-id "c")
          (broker-publish *broker* "a/x/retained" "r" :retain t) ; only a/# matches
          (subscribe c "a/#" :qos 1 :handler #'a)
          (subscribe c "a/+" :handler #'b)
          (subscribe c "c")
          (publish c "a/1" "one" :qos 1)
          (publish c "a/x/y" "deep" :qos 1)
          (publish c "c" "plain" :qos 1)
          (is (equal '("plain") (payloads (receive-all c))))
          (is (wait-until (lambda () (= 3 (length (a-payloads))))))
          (is (equal '("r" "one" "deep") (a-payloads)))
          (is (equal '("one") (b-payloads)) "overlapping filters each get the message")
          ;; UNSUBSCRIBE removes the handler; subscribing again without one
          ;; sends the messages to RECEIVE-MESSAGE.
          (unsubscribe c "a/#")
          (subscribe c "a/#")
          (publish c "a/x/z" "after" :qos 1)
          (is (equal '("r" "after") (payloads (receive-all c))) "with the retained message")
          (is (= 3 (length (a-payloads)))))))))

(test subscription-handler-refused-filter
  (with-test-broker (:authorize-subscribe (lambda (id user filter qos)
                                            (declare (ignore id user qos))
                                            (not (equal filter "denied"))))
    (with-test-client (c :client-id "c")
      (is (equal '(#x87 0) (subscribe c '("denied" "ok") :handler (lambda (c m) c m))))
      (is (equal '("ok") (loop for k being the hash-keys of (mqtt5::client-handlers c)
                               collect k))))))

(test subscription-handler-shared-and-reconnect
  (with-test-broker ()
    (with-collector (h)
      (with-test-client (c :client-id "c" :auto-reconnect t :reconnect-delay 0.2)
        (subscribe c "$share/g/s/#" :handler #'h)
        (broker-publish *broker* "s/1" "first")
        (is (wait-until (lambda () (equal '("first") (h-payloads)))))
        (kill-connection c)
        (is (wait-until (lambda () (not (connectedp c)))))
        (is (wait-until (lambda () (connectedp c))))
        (is (wait-until (lambda () (= 1 (broker-session-count *broker*)))))
        (sleep 0.3)                     ; the re-sent SUBSCRIBE
        (broker-publish *broker* "s/2" "second")
        (is (wait-until (lambda () (equal '("first" "second") (h-payloads)))))))))

(test connect-refused-fails-at-once
  ;; A server that is down refuses the connection, and CONNECT reports it at
  ;; once rather than after the connect timeout (usocket 0.9.0 on Linux
  ;; waited out the whole timeout).
  (let* ((port (free-port))
         (c (make-client :host "127.0.0.1" :port port :connect-timeout 20))
         (start (get-internal-real-time)))
    (signals error (connect c))
    (is (< (- (get-internal-real-time) start) (* 2 internal-time-units-per-second)))))
