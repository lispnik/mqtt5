;;;; redirect-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; CONNACK properties from authentication hooks, and server redirection
;;;; (4.11).

(in-package #:mqtt5/tests)

(in-suite broker)

(defun refusal (client)
  "Connect CLIENT, expecting a refusal; return the CONNECTION-REFUSED."
  (handler-case (progn (connect client)
                       (ignore-errors (disconnect client))
                       nil)
    (connection-refused (e) e)))

(defvar *broker2* nil)

(defmacro with-second-broker ((port-var &rest args) &body body)
  "Run BODY with another broker on a free local port, PORT-VAR bound to it,
and *BROKER2* to the broker."
  `(with-broker (*broker2* :listeners '((:host "127.0.0.1" :port 0)) ,@args)
     (let ((,port-var (broker-listener-port *broker2*)))
       ,@body)))

(test hook-refusal-with-properties
  ;; A refusal may carry a Reason String and User Properties (3.2.2.3.9,
  ;; 3.2.2.3.10).
  (with-test-broker (:authenticate
                     (lambda (id user pass)
                       (declare (ignore user pass))
                       (if (equal id "banned")
                           (values #x8A '(:reason-string "banned until tomorrow"
                                          :user-properties (("until" . "2026-12-17"))))
                           t)))
    (let ((e (refusal (test-client :client-id "banned"))))
      (is (typep e 'connection-refused))
      (when e
        (is (= #x8A (condition-reason-code e)))
        (is (equal "banned until tomorrow" (getf (condition-properties e) :reason-string)))
        (is (equal '(("until" . "2026-12-17"))
                   (getf (condition-properties e) :user-properties)))))
    (with-test-client (c :client-id "fine")
      (is (connectedp c)))))

(test hook-refusal-respects-request-problem-information
  ;; A client that sets Request Problem Information to 0 gets no Reason String
  ;; or User Properties (MQTT-3.1.2-29 allows them on CONNACK; we honour the
  ;; request).
  (with-test-broker (:authenticate
                     (lambda (id user pass)
                       (declare (ignore id user pass))
                       (values nil '(:reason-string "no" :user-properties (("a" . "b"))))))
    (let ((e (refusal (test-client :client-id "quiet" :request-problem-information nil))))
      (is (typep e 'connection-refused))
      (when e
        (is (= #x86 (condition-reason-code e)))
        (is (null (getf (condition-properties e) :reason-string)))
        (is (null (getf (condition-properties e) :user-properties)))))
    (let ((e (refusal (test-client :client-id "chatty"))))
      (when e
        (is (= #x86 (condition-reason-code e)))
        (is (equal "no" (getf (condition-properties e) :reason-string)))))))

(test hook-adds-connack-properties
  ;; The hook sees the CONNECT properties and adds to the CONNACK.
  (with-test-broker (:authenticate
                     (lambda (id user pass)
                       (declare (ignore id user pass))
                       (let ((asked (getf (connection-connect-properties *connection*)
                                          :user-properties)))
                         (values t (list :user-properties (cons '("tier" . "gold") asked)
                                         :reason-string "welcome"
                                         :server-keep-alive 7
                                         :session-expiry-interval 60
                                         :response-information "replies/"))))
                     :maximum-session-expiry-interval 3600)
    (with-test-client (c :client-id "gold" :keep-alive 30 :session-expiry-interval 10
                         :request-response-information t
                         :user-properties '(("plan" . "annual")))
      (is (equal '(("tier" . "gold") ("plan" . "annual"))
                 (client-server-property c :user-properties)))
      (is (equal "welcome" (client-server-property c :reason-string)))
      (is (eql 7 (client-server-property c :server-keep-alive)))
      (is (eql 60 (client-server-property c :session-expiry-interval)))
      (is (equal "replies/" (client-server-property c :response-information)))
      (let ((conn (broker-conn-for *broker* "gold")))
        (is (eql 7 (conn-keep-alive conn))))
      (with-broker-lock (*broker*)
        (is (eql 60 (session-expiry-interval
                     (gethash "gold" (broker-sessions *broker*)))))))
    ;; Response Information only when requested (MQTT-3.1.2-28); problem
    ;; information only when not refused (MQTT-3.1.2-29).
    (with-test-client (c :client-id "plain" :request-problem-information nil)
      (is (null (client-server-property c :response-information)))
      (is (null (client-server-property c :reason-string)))
      (is (null (client-server-property c :user-properties)))
      (is (eql 7 (client-server-property c :server-keep-alive))))))

(test hook-session-expiry-capped
  (with-test-broker (:authenticate (lambda (id user pass)
                                     (declare (ignore id user pass))
                                     (values t '(:session-expiry-interval 100000)))
                     :maximum-session-expiry-interval 3600)
    (with-test-client (c :client-id "capped" :session-expiry-interval 10)
      (is (eql 3600 (client-server-property c :session-expiry-interval))))))

(test hook-bad-connack-properties
  ;; Properties a hook may not set, or a code CONNACK cannot carry (3.2.2.2),
  ;; are the hook's error: 0x80 (Unspecified error).
  (let ((answer nil))
    (with-test-broker (:authenticate (lambda (id user pass)
                                       (declare (ignore id user pass))
                                       (values-list answer)))
      (dolist (try `((t (:assigned-client-identifier "x"))
                     (t (:user-properties (("a" . "b") . "c")))
                     (t (:reason-string ,(string (code-char 0))))
                     (t (:reason-string ,(make-string 70000 :initial-element #\x)))
                     (t (:maximum-qos 0))
                     (t (:server-reference "elsewhere:1883"))
                     (t (:server-keep-alive 70000))
                     (t (:user-properties ("not" "pairs")))
                     (t (:reason-string))
                     (#x86 (:server-reference "elsewhere:1883"))
                     (#x86 (:server-keep-alive 5))
                     (#x8E nil)))
        (setf answer try)
        (let ((e (refusal (test-client :client-id "bad"))))
          (is (and e (= #x80 (condition-reason-code e))) "~s accepted" try))))))

(test enhanced-auth-connack-properties
  (with-test-broker (:enhanced-authenticate
                     (lambda (id method data state)
                       (declare (ignore id method state))
                       (if (equalp data (utf8-encode "ok"))
                           (values :success nil nil '(:user-properties (("role" . "admin"))))
                           (values #x87 nil nil '(:reason-string "not you")))))
    (with-test-client (c :client-id "admin" :authentication-method "toy"
                         :authentication-data "ok")
      (is (equal '(("role" . "admin")) (client-server-property c :user-properties))))
    (let ((e (refusal (test-client :client-id "intruder" :authentication-method "toy"
                                   :authentication-data "no"))))
      (is (and e (= #x87 (condition-reason-code e))))
      (is (and e (equal "not you" (getf (condition-properties e) :reason-string)))))))

(test connack-trimmed-to-client-maximum-packet-size
  ;; The Reason String and User Properties are left out rather than exceed
  ;; the client's Maximum Packet Size (MQTT-3.2.2-19, MQTT-3.2.2-20).
  (with-test-broker (:authenticate (lambda (id user pass)
                                     (declare (ignore id user pass))
                                     (values nil (list :reason-string
                                                       (make-string 200 :initial-element #\x)))))
    (with-raw-connection (s)
      (let ((p (raw-connect s :client-id "small"
                              :properties '(:maximum-packet-size 64))))
        (is (typep p 'connack-packet))
        (is (= #x86 (packet-reason-code p)))
        (is (null (getf (packet-properties p) :reason-string)))))))

(test redirect-at-connack-bytes
  ;; CONNACK 0x9C with a Server Reference (3.2.2.3.16, 4.11).
  (with-test-broker (:redirect "h:1")
    (with-raw-connection (s)
      (raw-send s (make-instance 'connect-packet :client-id "raw"))
      (is (equalp (octets #x20 #x09 #x00 #x9C #x06 #x1C #x00 #x03 #x68 #x3A #x31)
                  (raw-read-octets s 11)))))
  (with-test-broker (:redirect "h:1" :redirect-permanent t)
    (with-raw-connection (s)
      (let ((p (raw-connect s :client-id "raw")))
        (is (= #x9D (packet-reason-code p)))
        (is (equal "h:1" (getf (packet-properties p) :server-reference)))))))

(test redirect-via-disconnect-bytes
  ;; DISCONNECT 0x9D with a Server Reference (3.14.2.2.5, 4.11).
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "raw")
      (is (broker-disconnect-client *broker* "raw" :server-reference "h:2"
                                                   :reason-code #x9D))
      (is (equalp (octets #xE0 #x08 #x9D #x06 #x1C #x00 #x03 #x68 #x3A #x32)
                  (raw-read-octets s 10))))
    (signals mqtt-error
      (broker-disconnect-client *broker* "raw" :server-reference "h:2" :reason-code #x98))
    (signals mqtt-error
      (broker-disconnect-client *broker* "raw" :reason-code #x86))))

(test redirect-at-connack-followed
  ;; Our client follows a broker's redirect to a second broker, end to end.
  (with-second-broker (port2)
    (let ((reference (format nil "127.0.0.1:~d" port2)))
      (with-test-broker (:redirect reference)
        (let ((c (test-client :client-id "wanderer" :keep-alive 0)))
          (handler-bind ((connection-refused #'use-server-reference))
            (connect c))
          (unwind-protect
               (progn
                 (is (connectedp c))
                 (is (= port2 (client-effective-port c)))
                 (is (broker-conn-for *broker2* "wanderer"))
                 (is (null (broker-conn-for *broker* "wanderer"))))
            (disconnect c)))
        ;; Changing it at run time; NIL stops redirecting.
        (setf (broker-redirect-permanent *broker*) t)
        (let ((e (refusal (test-client :client-id "w2"))))
          (is (and e (= #x9D (condition-reason-code e))))
          (is (and e (equal reference (condition-server-reference e)))))
        (setf (broker-redirect *broker*) nil)
        (with-test-client (c :client-id "w3")
          (is (connectedp c)))))))

(test hook-redirect-followed
  ;; The authentication hook sends one client elsewhere.
  (with-second-broker (port2)
    (let ((reference (format nil "127.0.0.1:~d" port2)))
      (with-test-broker (:authenticate (lambda (id user pass)
                                         (declare (ignore user pass))
                                         (if (equal id "moving")
                                             (values #x9C (list :server-reference reference
                                                                :reason-string "go there"))
                                             t)))
        (let ((c (test-client :client-id "moving" :keep-alive 0)))
          (handler-bind ((connection-refused
                           (lambda (e)
                             (is (equal "go there" (getf (condition-properties e)
                                                         :reason-string)))
                             (use-server-reference e))))
            (connect c))
          (unwind-protect (is (broker-conn-for *broker2* "moving"))
            (disconnect c)))))))

(test redirect-connected-clients
  ;; Draining: BROKER-REDIRECT-CLIENTS disconnects every client with 0x9C and
  ;; a Server Reference; auto-reconnecting clients go to the second broker.
  (with-second-broker (port2)
    (let ((reference (format nil "127.0.0.1:~d" port2))
          (reasons '()))
      (with-test-broker ()
        (let ((clients (loop for i below 3
                             collect (test-client :client-id (format nil "drain-~d" i)
                                                  :keep-alive 0 :auto-reconnect t
                                                  :reconnect-delay 30
                                                  :on-disconnect
                                                  (lambda (c reason)
                                                    (declare (ignore c))
                                                    (push reason reasons))))))
          (unwind-protect
               (progn
                 (mapc #'connect clients)
                 (setf (broker-redirect *broker*) reference)
                 (is (= 3 (broker-redirect-clients *broker* reference
                                                   :reason-string "draining")))
                 (is (wait-until (lambda ()
                                   (every (lambda (i)
                                            (broker-conn-for *broker2* (format nil "drain-~d" i)))
                                          '(0 1 2)))
                                 :timeout 10))
                 (is (wait-until (lambda () (every #'connectedp clients))))
                 (is (every (lambda (c) (= port2 (client-effective-port c))) clients))
                 (is (= 3 (length reasons)))
                 (is (every (lambda (r)
                              (and (typep r 'disconnected-by-server)
                                   (= #x9C (condition-reason-code r))
                                   (equal reference (condition-server-reference r))
                                   (equal "draining"
                                          (getf (condition-properties r) :reason-string))))
                            reasons))
                 (is (zerop (broker-redirect-clients *broker* reference))))
            (mapc (lambda (c) (ignore-errors (disconnect c))) clients)))))))
