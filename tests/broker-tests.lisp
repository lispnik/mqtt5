;;;; broker-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Broker behaviour, exercised through the client and through raw sockets.

(in-package #:mqtt5/tests)

(def-suite broker :in mqtt5 :description "Broker and client end to end")
(in-suite broker)

(test qos-levels
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (is (equal '(2) (subscribe sub "q/#" :qos 2)))
      (with-test-client (pub :client-id "pub")
        (is (null (publish pub "q/0" "zero" :qos 0)))
        (is (eql 0 (publish pub "q/1" "one" :qos 1)))
        (is (eql 0 (publish pub "q/2" "two" :qos 2)))
        (let ((ms (receive-all sub)))
          (is (equal '("zero" "one" "two") (payloads ms)))
          (is (equal '(0 1 2) (mapcar #'message-qos ms))))))))

(test qos-downgrade-to-subscription
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "d" :qos 1)
      (with-test-client (pub :client-id "pub")
        (publish pub "d" "x" :qos 2)
        (is (equal '(1) (mapcar #'message-qos (receive-all sub))))))))

(test properties-forwarded
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "p" :qos 1)
      (with-test-client (pub :client-id "pub")
        (publish pub "p" "{}" :qos 1
                              :properties '(:content-type "application/json"
                                            :payload-format-indicator 1
                                            :response-topic "reply/here"
                                            :correlation-data "abc"
                                            :message-expiry-interval 100
                                            :user-properties (("a" . "1") ("a" . "2"))))
        (let ((m (receive-message sub :timeout 3)))
          (is (string= "application/json" (message-property m :content-type)))
          (is (= 1 (message-property m :payload-format-indicator)))
          (is (string= "reply/here" (message-property m :response-topic)))
          (is (equalp (utf8-encode "abc") (message-property m :correlation-data)))
          (is (<= 99 (message-property m :message-expiry-interval) 100))
          (is (equal '(("a" . "1") ("a" . "2")) (message-user-properties m))))))))

(test puback-no-matching-subscribers
  (with-test-broker ()
    (with-test-client (pub :client-id "pub")
      (is (eql #x10 (publish pub "nobody/home" "x" :qos 1)))
      (is (eql #x10 (publish pub "nobody/home" "x" :qos 2))))))

(test retained-messages
  (with-test-broker ()
    (with-test-client (pub :client-id "pub")
      (publish pub "r/a" "A" :qos 1 :retain t)
      (publish pub "r/b" "B" :qos 1 :retain t)
      (is (= 2 (broker-retained-count *broker*)))
      (with-test-client (sub :client-id "sub")
        (subscribe sub "r/+" :qos 1)
        (let ((ms (receive-all sub)))
          (is (equal '("A" "B") (sort (payloads ms) #'string<)))
          (is (every #'message-retain ms) "retained delivery has RETAIN set")))
      ;; Empty payload deletes.
      (publish pub "r/a" nil :qos 1 :retain t)
      (is (= 1 (broker-retained-count *broker*))))))

(test retain-handling-and-retain-as-published
  (with-test-broker ()
    (with-test-client (pub :client-id "pub")
      (publish pub "rh" "kept" :qos 1 :retain t)
      (with-test-client (sub :client-id "sub")
        ;; 2: never send retained on subscribe
        (subscribe sub '("rh" :qos 1 :retain-handling 2))
        (is (null (receive-all sub :timeout 0.3)))
        ;; 1: only for a new subscription -- this one already exists
        (subscribe sub '("rh" :qos 1 :retain-handling 1))
        (is (null (receive-all sub :timeout 0.3)))
        ;; 0: always
        (subscribe sub '("rh" :qos 1 :retain-handling 0))
        (is (equal '("kept") (payloads (receive-all sub))))
        ;; Live messages: RETAIN cleared unless retain-as-published.
        (publish pub "rh" "live" :qos 1 :retain t)
        (is (equal '(nil) (mapcar #'message-retain (receive-all sub))))
        (subscribe sub '("rh" :qos 1 :retain-handling 2 :retain-as-published t))
        (publish pub "rh" "live2" :qos 1 :retain t)
        (is (equal '(t) (mapcar #'message-retain (receive-all sub))))))))

(test no-local
  (with-test-broker ()
    (with-test-client (c :client-id "self")
      (subscribe c '("nl" :qos 1 :no-local t))
      (publish c "nl" "mine" :qos 1)
      (is (null (receive-all c :timeout 0.3)))
      (with-test-client (other :client-id "other")
        (publish other "nl" "theirs" :qos 1)
        (is (equal '("theirs") (payloads (receive-all c))))))))

(test overlapping-subscriptions-and-identifiers
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "o/+" :qos 0 :subscription-identifier 1)
      (subscribe sub "o/#" :qos 2 :subscription-identifier 2)
      (with-test-client (pub :client-id "pub")
        (publish pub "o/x" "once" :qos 2)
        (let ((ms (receive-all sub)))
          (is (= 1 (length ms)) "one copy for overlapping subscriptions")
          (is (= 2 (message-qos (first ms))) "highest granted QoS")
          (is (equal '(1 2) (message-property (first ms) :subscription-identifiers))))))))

(test unsubscribe-reason-codes
  (with-test-broker ()
    (with-test-client (c :client-id "c")
      (subscribe c "u/1")
      (is (equal '(0 #x11) (unsubscribe c '("u/1" "u/2"))))
      (with-test-client (pub :client-id "pub")
        (publish pub "u/1" "gone" :qos 1)
        (is (null (receive-all c :timeout 0.3)))))))

(test invalid-filters-rejected-in-suback
  (with-test-broker ()
    (with-raw-connection (s)
      (is (typep (raw-connect s :client-id "raw") 'connack-packet))
      (raw-send s (make-instance 'subscribe-packet
                                 :id 1 :subscriptions (list (make-subscription "a/#/b")
                                                            (make-subscription "$share/g")
                                                            (make-subscription "ok"))))
      (let ((ack (raw-read s)))
        (is (typep ack 'suback-packet))
        (is (equal '(#x8F #x8F 0) (packet-reason-codes ack)))))))

(test will-on-abnormal-disconnect
  (with-test-broker ()
    (with-test-client (watcher :client-id "watcher")
      (subscribe watcher "wills/#" :qos 1)
      (let ((c (test-client :client-id "dying" :keep-alive 0
                            :will '(:topic "wills/dying" :payload "gone" :qos 1))))
        (connect c)
        (kill-connection c)
        (is (equal '("gone") (payloads (receive-all watcher))))
        (ignore-errors (disconnect c))))))

(test no-will-on-normal-disconnect
  (with-test-broker ()
    (with-test-client (watcher :client-id "watcher")
      (subscribe watcher "wills/#" :qos 1)
      (let ((c (test-client :client-id "polite" :will '(:topic "wills/polite" :payload "x"))))
        (connect c)
        (disconnect c)
        (is (null (receive-all watcher :timeout 0.5))))
      (let ((c (test-client :client-id "explicit" :will '(:topic "wills/explicit" :payload "y"))))
        (connect c)
        (disconnect c :reason-code #x04)
        (is (equal '("y") (payloads (receive-all watcher))))))))

(test will-delay-cancelled-by-reconnect
  (with-test-broker ()
    (with-test-client (watcher :client-id "watcher")
      (subscribe watcher "wills/#" :qos 1)
      (let ((c (test-client :client-id "flaky" :clean-start nil :session-expiry-interval 60
                            :will '(:topic "wills/flaky" :payload "late"
                                    :properties (:will-delay-interval 2)))))
        (connect c)
        (kill-connection c)
        (sleep 0.5)
        (ignore-errors (disconnect c))
        (let ((c2 (test-client :client-id "flaky" :clean-start nil :session-expiry-interval 60)))
          (connect c2)
          (is (client-session-present c2))
          (is (null (receive-all watcher :timeout 2.5)) "reconnect cancels the delayed will")
          (disconnect c2))))))

(test will-delay-fires
  (with-test-broker ()
    (with-test-client (watcher :client-id "watcher")
      (subscribe watcher "wills/#" :qos 1)
      (let ((c (test-client :client-id "slow" :session-expiry-interval 60
                            :will '(:topic "wills/slow" :payload "eventually"
                                    :properties (:will-delay-interval 1)))))
        (connect c)
        (kill-connection c)
        (is (null (receive-all watcher :timeout 0.5)) "not before the delay")
        (is (equal '("eventually") (payloads (receive-all watcher :timeout 2))))
        (ignore-errors (disconnect c))))))

(test persistent-session-queues-messages
  (with-test-broker ()
    (let ((c (test-client :client-id "durable" :clean-start t :session-expiry-interval 60)))
      (connect c)
      (subscribe c "jobs" :qos 1)
      (disconnect c))
    (with-test-client (pub :client-id "pub")
      (dotimes (i 3) (publish pub "jobs" (format nil "job~d" i) :qos 1)))
    (with-test-client (c :client-id "durable" :clean-start nil :session-expiry-interval 60)
      (is (client-session-present c))
      (is (equal '("job0" "job1" "job2") (payloads (receive-all c)))))))

(test clean-start-discards-session
  (with-test-broker ()
    (let ((c (test-client :client-id "fresh" :session-expiry-interval 60)))
      (connect c)
      (subscribe c "x" :qos 1)
      (disconnect c))
    (with-test-client (c :client-id "fresh" :clean-start t)
      (is (not (client-session-present c)))
      (with-test-client (pub :client-id "pub")
        (is (eql #x10 (publish pub "x" "nobody" :qos 1)))))))

(test session-expiry
  (with-test-broker ()
    (let ((c (test-client :client-id "brief" :session-expiry-interval 1)))
      (connect c)
      (subscribe c "x" :qos 1)
      (disconnect c))
    (is (= 1 (broker-session-count *broker*)))
    (is (wait-until (lambda () (zerop (broker-session-count *broker*))) :timeout 3))))

(test disconnect-can-change-session-expiry
  (with-test-broker ()
    (let ((c (test-client :client-id "changer" :session-expiry-interval 60)))
      (connect c)
      (disconnect c :session-expiry-interval 0))
    (is (wait-until (lambda () (zerop (broker-session-count *broker*))) :timeout 2))))

(test session-takeover
  (with-test-broker ()
    (let* ((reason nil)
           (first (test-client :client-id "same"
                               :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e)))))
      (connect first)
      (with-test-client (second :client-id "same")
        (is (wait-until (lambda () reason)))
        (is (typep reason 'disconnected-by-server))
        (is (= #x8E (condition-reason-code reason)))
        (is (connectedp second)))
      (ignore-errors (disconnect first)))))

(test assigned-client-identifier
  (with-test-broker ()
    (with-test-client (c :client-id "")
      (is (plusp (length (client-client-id c))))
      (is (equal (client-client-id c) (client-server-property c :assigned-client-identifier))))))

(test shared-subscription-distribution
  (with-test-broker ()
    (with-test-client (a :client-id "worker-a")
      (with-test-client (b :client-id "worker-b")
        (subscribe a "$share/workers/tasks" :qos 1)
        (subscribe b "$share/workers/tasks" :qos 1)
        (with-test-client (pub :client-id "pub")
          (dotimes (i 10) (publish pub "tasks" (format nil "~d" i) :qos 1))
          (let ((ga (receive-all a)) (gb (receive-all b)))
            (is (= 10 (+ (length ga) (length gb))))
            (is (plusp (length ga)))
            (is (plusp (length gb)))))))))

(test shared-subscription-no-local-is-protocol-error
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "raw")
      (raw-send s (make-instance 'subscribe-packet
                                 :id 1 :subscriptions (list (make-subscription "$share/g/t"
                                                                               :no-local t))))
      (let ((p (raw-read s)))
        (is (typep p 'disconnect-packet))
        (is (= #x82 (packet-reason-code p)))))))

(test broker-rejects-invalid-reason-code
  ;; 0x92 is not a PUBACK reason code (MQTT-3.4.2-1): a protocol error.
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "raw")
      (raw-send s (make-instance 'puback-packet :id 1 :reason-code #x92))
      (let ((p (raw-read s)))
        (is (typep p 'disconnect-packet))
        (is (= #x82 (packet-reason-code p)))))))

(test client-topic-aliases
  (with-test-broker (:topic-alias-maximum 4)
    (with-test-client (sub :client-id "sub")
      (subscribe sub "alias/#")
      (with-test-client (pub :client-id "pub" :auto-topic-alias t)
        (dotimes (i 3) (publish pub "alias/long/topic/name" (format nil "~d" i) :qos 1))
        (publish pub "alias/other" "o" :qos 1)
        (let ((ms (receive-all sub)))
          (is (equal '("alias/long/topic/name" "alias/long/topic/name"
                       "alias/long/topic/name" "alias/other")
                     (mapcar #'message-topic ms))))))))

(test topic-alias-errors
  (with-test-broker (:topic-alias-maximum 2)
    (with-raw-connection (s)
      (raw-connect s :client-id "raw")
      (raw-send s (make-instance 'publish-packet :topic "" :properties '(:topic-alias 1)))
      (let ((p (raw-read s)))
        (is (typep p 'disconnect-packet))
        (is (= #x82 (packet-reason-code p)) "unknown alias")))
    (with-raw-connection (s)
      (raw-connect s :client-id "raw2")
      (raw-send s (make-instance 'publish-packet :topic "a" :properties '(:topic-alias 3)))
      (let ((p (raw-read s)))
        (is (= #x94 (packet-reason-code p)) "alias above maximum")))))

;;; Outbound topic aliases (3.3.2.3.4)

(defun raw-subscribe (s filter &key (qos 0))
  (raw-send s (make-instance 'subscribe-packet
                             :id 1 :subscriptions (list (make-subscription filter :qos qos))))
  (raw-read s))

(defun read-publishes (s n)
  "Read N PUBLISH packets, as a list of (topic alias) in arrival order."
  (loop repeat n
        for p = (raw-read s)
        collect (if (typep p 'publish-packet)
                    (list (packet-topic p) (getf (packet-properties p) :topic-alias))
                    p)))

(test outbound-topic-aliases-lru
  ;; The second PUBLISH on a topic carries only the alias and an empty topic
  ;; name; with every alias in use the least recently used one is reassigned;
  ;; aliases never exceed the client's maximum (MQTT-3.3.2-11); short topics
  ;; are sent in full.
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "raw" :properties '(:topic-alias-maximum 2))
      (is (typep (raw-subscribe s "#") 'suback-packet))
      (dolist (topic '("oa/aaaa" "oa/aaaa" "oa/bbbb" "oa/aaaa" "oa/cccc" "oa/bbbb"
                       "oa/cccc" "x/y" "x/y"))
        (broker-publish *broker* topic "m"))
      (is (equal '(("oa/aaaa" 1) ("" 1) ("oa/bbbb" 2) ("" 1)
                   ("oa/cccc" 2)      ; replaces oa/bbbb, the least recently used
                   ("oa/bbbb" 1)      ; replaces oa/aaaa
                   ("" 2)
                   ("x/y" nil) ("x/y" nil))
                 (read-publishes s 9))))))

(test outbound-topic-aliases-not-advertised
  ;; No Topic Alias Maximum, or 0, means no aliases (MQTT-3.1.2-27).
  (with-test-broker ()
    (dolist (props '(() (:topic-alias-maximum 0)))
      (with-raw-connection (s)
        (raw-connect s :client-id "raw" :properties props)
        (raw-subscribe s "#")
        (dotimes (i 2) (broker-publish *broker* "no/alias/topic" "m"))
        (is (equal '(("no/alias/topic" nil) ("no/alias/topic" nil))
                   (read-publishes s 2))))))
  ;; Nor when the broker is told not to use them.
  (with-test-broker (:outbound-topic-aliases nil)
    (with-raw-connection (s)
      (raw-connect s :client-id "raw" :properties '(:topic-alias-maximum 5))
      (raw-subscribe s "#")
      (dotimes (i 2) (broker-publish *broker* "no/alias/topic" "m"))
      (is (equal '(("no/alias/topic" nil) ("no/alias/topic" nil))
                 (read-publishes s 2))))))

(test outbound-topic-aliases-reset-on-reconnect
  ;; Aliases belong to a network connection (MQTT-3.3.2-7): the QoS 1
  ;; messages resent to a resumed session start with the full topic.
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "resume" :clean-start t
                     :properties '(:topic-alias-maximum 4 :session-expiry-interval 60))
      (raw-subscribe s "#" :qos 1)
      (dotimes (i 2) (broker-publish *broker* "resend/topic" "m" :qos 1))
      ;; Not acknowledged.
      (is (equal '(("resend/topic" 1) ("" 1)) (read-publishes s 2))))
    (with-raw-connection (s)
      (let ((ack (raw-connect s :client-id "resume" :clean-start nil
                                :properties '(:topic-alias-maximum 4
                                              :session-expiry-interval 60))))
        (is (packet-session-present ack)))
      (let ((resent (loop repeat 2 collect (raw-read s))))
        (is (every (lambda (p) (and (typep p 'publish-packet) (packet-dup p))) resent))
        (is (equal '(("resend/topic" 1) ("" 1))
                   (mapcar (lambda (p) (list (packet-topic p)
                                             (getf (packet-properties p) :topic-alias)))
                           resent)))
        (dolist (p resent)
          (raw-send s (make-instance 'puback-packet :id (packet-id p))))))
    ;; A client that no longer accepts aliases gets none on resend.
    (broker-publish *broker* "resend/topic" "m" :qos 1)
    (with-raw-connection (s)
      (raw-connect s :client-id "resume" :clean-start nil
                     :properties '(:session-expiry-interval 60))
      (let ((p (raw-read s)))
        (is (typep p 'publish-packet))
        (is (equal "resend/topic" (packet-topic p)))
        (is (null (getf (packet-properties p) :topic-alias)))))))

(test outbound-topic-alias-respects-maximum-packet-size
  ;; Assigning an alias adds 3 octets. A packet that only fits without them
  ;; is sent in full, without an alias (3.1.2.11.4); a smaller one later on
  ;; the same topic gets one.
  (let* ((topic "size/topic/name")
         (full (length (encode-packet (make-instance 'publish-packet :topic topic
                                                                     :payload "0123456789")))))
    (with-test-broker ()
      (with-raw-connection (s)
        (raw-connect s :client-id "raw"
                       :properties (list :topic-alias-maximum 4 :maximum-packet-size full))
        (raw-subscribe s "#")
        (broker-publish *broker* topic "0123456789")
        (broker-publish *broker* topic "0123456789")
        (broker-publish *broker* topic "0123")
        (broker-publish *broker* topic "0123456789")
        (broker-publish *broker* topic "0123456789x") ; too large even with an alias
        (broker-publish *broker* topic "end")
        (is (equal `((,topic nil) (,topic nil) (,topic 1) ("" 1) ("" 1))
                   (read-publishes s 5)))))))

(test outbound-topic-aliases-end-to-end
  ;; Our client resolves the aliases the broker sends, including when the
  ;; table is too small for the topics in use and aliases are reassigned.
  (with-test-broker ()
    (dolist (max '(16 2))
      (with-test-client (sub :client-id "sub" :topic-alias-maximum max)
        (subscribe sub "e2e/#" :qos 1)
        (with-test-client (pub :client-id "pub")
          (let ((sent (loop for i below 60
                            collect (format nil "e2e/topic/number/~d" (mod (* i 7) 5)))))
            (loop for topic in sent for i from 0
                  do (publish pub topic topic :qos (mod i 2)))
            (let ((ms (receive-all sub)))
              (is (= 60 (length ms)))
              (is (every (lambda (m) (equal (message-topic m) (message-payload-string m)))
                         ms))
              (is (equal sent (mapcar #'message-topic ms)))
              (is (notany (lambda (m) (message-property m :topic-alias)) ms)))))))))

(test server-receive-maximum-is-honoured
  (with-test-broker (:receive-maximum 2)
    (with-test-client (sub :client-id "sub")
      (subscribe sub "rm" :qos 2)
      (with-test-client (pub :client-id "pub")
        (is (= 2 (client-server-property pub :receive-maximum)))
        (let ((ops (loop for i below 20
                         collect (publish pub "rm" (format nil "~d" i) :qos 2 :wait nil))))
          (is (= 20 (length ops)))
          (is (= 20 (length (receive-all sub :timeout 1)))))))))

(test client-receive-maximum-flow-control
  (with-test-broker ()
    (with-test-client (sub :client-id "slowpoke" :receive-maximum 1
                           :on-message (lambda (c m) (declare (ignore c m)) (sleep 0.02)))
      (subscribe sub "flow" :qos 1)
      (let ((count 0) (lock (bt:make-lock)))
        (setf (mqtt5::client-on-message sub)
              (lambda (c m) (declare (ignore c m))
                (bt:with-lock-held (lock) (incf count))))
        (with-test-client (pub :client-id "pub")
          (dotimes (i 25) (publish pub "flow" "x" :qos 1))
          (is (wait-until (lambda () (= 25 count)) :timeout 5)))))))

(test receive-maximum-exceeded-disconnects
  (with-test-broker (:receive-maximum 1)
    (with-raw-connection (s)
      (raw-connect s :client-id "greedy")
      (raw-send s (make-instance 'publish-packet :topic "t" :qos 2 :id 1))
      (is (typep (raw-read s) 'pubrec-packet))
      (raw-send s (make-instance 'publish-packet :topic "t" :qos 2 :id 2))
      (let ((p (raw-read s)))
        (is (typep p 'disconnect-packet))
        (is (= #x93 (packet-reason-code p)))))))

(test qos2-duplicate-not-redelivered
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "dup" :qos 2)
      (with-raw-connection (s)
        (raw-connect s :client-id "raw")
        (raw-send s (make-instance 'publish-packet :topic "dup" :qos 2 :id 9 :payload "once"))
        (is (typep (raw-read s) 'pubrec-packet))
        (raw-send s (make-instance 'publish-packet :topic "dup" :qos 2 :id 9 :dup t :payload "once"))
        (is (typep (raw-read s) 'pubrec-packet))
        (raw-send s (make-instance 'pubrel-packet :id 9))
        (is (typep (raw-read s) 'pubcomp-packet))
        (raw-send s (make-instance 'pubrel-packet :id 9))
        (is (= #x92 (packet-reason-code (raw-read s))) "second PUBREL: id not found"))
      (is (equal '("once") (payloads (receive-all sub)))))))

(test message-expiry
  (with-test-broker ()
    (with-test-client (pub :client-id "pub")
      (publish pub "exp/retained" "short" :qos 1 :retain t
                                          :properties '(:message-expiry-interval 1))
      (sleep 2.1)
      (with-test-client (sub :client-id "sub")
        (subscribe sub "exp/#" :qos 1)
        (is (null (receive-all sub :timeout 0.3)) "expired retained message not delivered")))
    ;; Queued for an offline session.
    (let ((c (test-client :client-id "offline" :session-expiry-interval 60)))
      (connect c)
      (subscribe c "exp/q" :qos 1)
      (disconnect c))
    (with-test-client (pub :client-id "pub")
      (publish pub "exp/q" "stale" :qos 1 :properties '(:message-expiry-interval 1))
      (publish pub "exp/q" "fresh" :qos 1 :properties '(:message-expiry-interval 60)))
    (sleep 2.1)
    (with-test-client (c :client-id "offline" :clean-start nil :session-expiry-interval 60)
      (is (equal '("fresh") (payloads (receive-all c)))))))

(test dollar-topics-not-matched-by-wildcards
  (with-test-broker ()
    (with-test-client (sub :client-id "sub")
      (subscribe sub "#")
      (subscribe sub "$SYS/#")
      (broker-publish *broker* "$SYS/uptime" "1")
      (broker-publish *broker* "normal" "2")
      (let ((ms (receive-all sub)))
        (is (equal '("$SYS/uptime" "normal") (sort (mapcar #'message-topic ms) #'string<)))
        (is (= 2 (length ms)) "$SYS message delivered once, via $SYS/#")))))

(test authentication
  (with-test-broker (:authenticate (lambda (id user pass)
                                     (declare (ignore id))
                                     (and (equal user "alice")
                                          (equalp pass (utf8-encode "secret")))))
    (with-test-client (c :client-id "a" :username "alice" :password "secret")
      (is (connectedp c)))
    (handler-case (progn (connect (test-client :client-id "b" :username "alice" :password "wrong"))
                         (fail "connected with a bad password"))
      (connection-refused (e) (is (= #x86 (condition-reason-code e)))))))

(test enhanced-authentication
  ;; A toy challenge/response: the server sends a nonce, the client must
  ;; return it reversed.
  (let ((server (lambda (id method data state)
                  (declare (ignore id method))
                  (cond ((null state) (values :continue "nonce-123" :challenged))
                        ((equalp data (utf8-encode (reverse "nonce-123")))
                         (values :success "welcome" nil))
                        (t (values :fail nil nil)))))
        (client (lambda (c method data rc)
                  (declare (ignore c method rc))
                  (reverse (utf8-decode data)))))
    (with-test-broker (:enhanced-authenticate server)
      (with-test-client (c :client-id "e" :authentication-method "REVERSE" :auth-handler client)
        (is (connectedp c))
        (is (equalp (utf8-encode "welcome") (client-server-property c :authentication-data)))
        (is (equalp (utf8-encode "welcome")
                    (getf (reauthenticate c :timeout 5) :authentication-data))))
      (handler-case (progn (connect (test-client :client-id "e2" :authentication-method "REVERSE"
                                                 :auth-handler (lambda (&rest r)
                                                                 (declare (ignore r)) "wrong")))
                           (fail "authenticated with a wrong answer"))
        (connection-refused (e) (is (= #x87 (condition-reason-code e))))))
    (with-test-broker ()
      (handler-case (progn (connect (test-client :client-id "e3" :authentication-method "NOPE"
                                                 :auth-handler client))
                           (fail "connected with an unsupported method"))
        (connection-refused (e) (is (= #x8C (condition-reason-code e))))))))

(test authorization
  (with-test-broker (:authorize-publish (lambda (id user topic qos retain)
                                          (declare (ignore id user qos retain))
                                          (not (eql 0 (search "secret/" topic))))
                     :authorize-subscribe (lambda (id user filter qos)
                                            (declare (ignore id user qos))
                                            (cond ((string= filter "forbidden") nil)
                                                  ((string= filter "capped") 0)
                                                  (t t))))
    (with-test-client (c :client-id "c")
      (is (equal '(#x87 0 1) (subscribe c '(("forbidden" :qos 1) ("capped" :qos 2)
                                            ("open" :qos 1)))))
      (handler-case (progn (publish c "secret/x" "no" :qos 1) (fail "publish allowed"))
        (operation-failed (e) (is (= #x87 (condition-reason-code e))))))))

(test maximum-qos
  (with-test-broker (:maximum-qos 1)
    (with-test-client (c :client-id "c")
      (is (= 1 (client-server-property c :maximum-qos)))
      (is (equal '(1) (subscribe c "m" :qos 2)))
      (signals operation-failed (publish c "m" "x" :qos 2)))))

(test maximum-packet-size
  (with-test-broker (:maximum-packet-size 128)
    (with-test-client (c :client-id "c")
      (signals packet-too-large (publish c "big" (make-string 200 :initial-element #\x) :qos 1))
      (is (eql #x10 (publish c "small" "ok" :qos 1)))))
  ;; Messages larger than the client's limit are discarded by the broker.
  (with-test-broker ()
    (with-test-client (small :client-id "small" :maximum-packet-size 64)
      (subscribe small "sz" :qos 1)
      (with-test-client (pub :client-id "pub")
        (publish pub "sz" (make-string 100 :initial-element #\x) :qos 1)
        (publish pub "sz" "fits" :qos 1)
        (is (equal '("fits") (payloads (receive-all small))))))))

(test retain-not-available
  (with-test-broker (:retain-available nil)
    (with-test-client (c :client-id "c")
      (signals operation-failed (publish c "r" "x" :qos 1 :retain t)))))

(test request-response
  (with-test-broker (:response-information "replies")
    (with-test-client (svc :client-id "service"
                           :on-message (lambda (c m)
                                         (publish c (message-property m :response-topic)
                                                  (string-upcase (message-payload-string m))
                                                  :qos 1 :wait nil
                                                  :properties (list :correlation-data
                                                                    (message-property
                                                                     m :correlation-data)))))
      (subscribe svc "svc/upcase" :qos 1)
      (with-test-client (c :client-id "caller" :request-response-information t)
        (is (string= "replies" (client-server-property c :response-information)))
        (is (string= "HELLO" (message-payload-string
                              (request c "svc/upcase" "hello" :timeout 5))))
        (is (string= "AGAIN" (message-payload-string
                              (request c "svc/upcase" "again" :timeout 5))))))))

(test keep-alive-timeout
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "silent" :keep-alive 1)
      (let ((start (get-internal-real-time))
            (p (raw-read s)))
        (is (typep p 'disconnect-packet))
        (is (= #x8D (packet-reason-code p)))
        (is (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 3))))))

(test server-keep-alive
  (with-test-broker (:server-keep-alive 1)
    (with-test-client (c :client-id "c" :keep-alive 300)
      (is (= 1 (client-server-property c :server-keep-alive)))
      (sleep 2.5)
      (is (connectedp c) "client pings at the server's keep alive"))))

(test protocol-version-3-refused
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-send s (octets #x10 #x0D #x00 #x04 #x4D #x51 #x54 #x54 #x04 #x02 #x00 #x3C #x00 #x01 #x61))
      (is (equalp (octets #x20 #x02 #x00 #x01) (raw-read-octets s 4))))))

(test first-packet-must-be-connect
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-send s (make-instance 'pingreq-packet))
      (is (member (raw-read s) '(nil :closed))))))

(test malformed-connect-gets-connack
  (with-test-broker ()
    (with-raw-connection (s)
      (let ((wire (encode-packet (make-instance 'connect-packet :client-id "a"))))
        (setf (aref wire 9) (logior (aref wire 9) 1))
        (raw-send s wire)
        (let ((p (raw-read s)))
          (is (typep p 'connack-packet))
          (is (= #x81 (packet-reason-code p))))))))

(test stop-broker-disconnects-clients
  (let ((reason nil))
    (with-test-broker ()
      (let ((c (test-client :client-id "c"
                            :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e)))))
        (connect c)
        (stop-broker *broker*)
        (is (wait-until (lambda () reason)))
        (is (= #x8B (condition-reason-code reason)))
        (ignore-errors (disconnect c))))))

;;; Hooks, in-process subscribers and administration

(test hooks-see-connection
  (let ((seen '()))
    (with-test-broker (:authenticate
                       (lambda (id user pass)
                         (declare (ignore user pass))
                         (push (list :auth id (connection-peer-address *connection*)
                                     (integerp (connection-peer-port *connection*))
                                     (connection-peer-certificate *connection*))
                               seen)
                         t)
                       :authorize-publish
                       (lambda (id user topic qos retain)
                         (declare (ignore user qos retain))
                         (push (list :pub id topic (connection-client-id *connection*)) seen)
                         t))
      (with-test-client (c :client-id "hooked")
        (publish c "t/1" "x" :qos 1)))
    (is (equal '((:auth "hooked" "127.0.0.1" t nil)
                 (:pub "hooked" "t/1" "hooked"))
               (reverse seen)))))

(test notification-hooks
  (let ((events '()) (lock (bt:make-lock)))
    (flet ((note (e) (bt:with-lock-held (lock) (push e events))))
      (with-test-broker (:on-connect
                         (lambda (conn)
                           (note (list :connect (connection-client-id conn)
                                       (eq conn *connection*)
                                       (integerp (connection-connected-at conn)))))
                         :on-publish
                         (lambda (conn m)
                           (note (list :publish (connection-client-id conn) (message-topic m)
                                       (message-payload-string m))))
                         :on-disconnect
                         (lambda (conn) (note (list :disconnect (connection-client-id conn)))))
        (with-test-client (c :client-id "watched")
          (publish c "t/1" "hello" :qos 1))
        (is (wait-until (lambda () (bt:with-lock-held (lock) (= 3 (length events))))))
        (is (equal '((:connect "watched" t t)
                     (:publish "watched" "t/1" "hello")
                     (:disconnect "watched"))
                   (reverse events)))))))

(test hook-errors-are-contained
  (with-test-broker (:on-connect (lambda (conn) (declare (ignore conn)) (error "boom")))
    (with-test-client (c :client-id "c")
      (is (connectedp c))
      (is (null (publish c "t" "x" :qos 0))))))

(test broker-subscribe-in-process
  (with-test-broker ()
    (let ((got '()) (lock (bt:make-lock)))
      (broker-publish *broker* "s/retained" "old" :retain t)
      (let ((sub (broker-subscribe *broker* "s/#"
                                   (lambda (m)
                                     (bt:with-lock-held (lock)
                                       (push (message-payload-string m) got))))))
        (with-test-client (c :client-id "p")
          ;; A local subscriber counts as a match, so no 0x10 (3.4.2.1).
          (is (eql 0 (publish c "s/a" "one" :qos 1)))
          (broker-publish *broker* "s/b" "two")
          (publish c "other" "ignored" :qos 1)
          (is (wait-until (lambda () (bt:with-lock-held (lock) (= 3 (length got))))))
          (is (equal '("old" "one" "two") (reverse got)))
          (is-true (broker-unsubscribe *broker* sub))
          (is (null (broker-unsubscribe *broker* sub)))
          (is (eql #x10 (publish c "s/c" "three" :qos 1)))
          (sleep 0.2)
          (is (= 3 (length got))))))
    (signals mqtt-error (broker-subscribe *broker* "a/#/b" #'identity))
    (signals mqtt-error (broker-subscribe *broker* "$share/g/a" #'identity))))

(test broker-admin
  (with-test-broker ()
    (let ((reason nil))
      (with-test-client (a :client-id "a" :session-expiry-interval 300)
        (let ((b (test-client :client-id "b" :session-expiry-interval 300
                              :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e)))))
          (connect b)
          (is (equal '("a" "b") (mapcar #'connection-client-id (broker-clients *broker*))))
          (is (equal '("a" "b") (broker-session-ids *broker*)))
          ;; Disconnecting keeps the session.
          (is-true (broker-disconnect-client *broker* "b"))
          (is (wait-until (lambda () reason)))
          (is (typep reason 'disconnected-by-server))
          (is (= #x98 (condition-reason-code reason)))
          (is (wait-until (lambda () (equal '("a") (mapcar #'connection-client-id
                                                           (broker-clients *broker*))))))
          (is (equal '("a" "b") (broker-session-ids *broker*)))
          (is (null (broker-disconnect-client *broker* "b")))
          ;; Deleting a session of a disconnected client.
          (is-true (broker-delete-session *broker* "b"))
          (is (equal '("a") (broker-session-ids *broker*)))
          (is (null (broker-delete-session *broker* "nobody")))
          ;; Deleting the session of a connected client disconnects it.
          (is-true (broker-delete-session *broker* "a"))
          (is (wait-until (lambda () (null (broker-session-ids *broker*)))))
          (is (wait-until (lambda () (not (connectedp a))))))))
    (broker-publish *broker* "r/2" "two" :retain t)
    (broker-publish *broker* "r/1" "one" :retain t)
    (broker-publish *broker* "q" "q" :retain t)
    (broker-publish *broker* "$x/y" "sys" :retain t)
    (is (equal '("q" "r/1" "r/2") (mapcar #'message-topic (broker-retained-messages *broker*))))
    (is (equal '("one" "two") (payloads (broker-retained-messages *broker* "r/+"))))
    (is (= 2 (broker-clear-retained *broker* "r/#")))
    (is (equal '("q") (mapcar #'message-topic (broker-retained-messages *broker*))))
    (is (equal '("$x/y") (mapcar #'message-topic (broker-retained-messages *broker* "$x/#"))))))

(test broker-send-queue-limit
  (with-test-broker (:max-send-queue 5)
    (with-raw-connection (s)
      (raw-connect s :client-id "slow")
      (raw-send s (make-instance 'subscribe-packet :id 1
                                 :subscriptions (list (make-subscription "big"))))
      (raw-read s)
      ;; The subscriber stops reading; its socket buffers fill, then its queue.
      (with-test-client (p :client-id "p")
        (let ((payload (make-array 65536 :element-type '(unsigned-byte 8) :initial-element 1))
              (max 0))
          (dotimes (i 300)
            (publish p "big" payload)
            (let ((conn (broker-conn-for *broker* "slow")))
              (when conn (setf max (max max (mailbox-count (conn-outbox conn)))))))
          (publish p "barrier" "x" :qos 1)
          (is (<= max 5) "send queue grew to ~d" max)
          (is (connectedp p)))))))

;;; Resource limits

(defun deep-topic (levels)
  (format nil "~{~a~^/~}" (loop repeat levels collect "a")))

(defun publish-code (client topic payload &rest args)
  "The reason code of a QoS 1 PUBLISH, success or failure."
  (handler-case (apply #'publish client topic payload :qos 1 args)
    (operation-failed (e) (condition-reason-code e))))

(defun connect-code (client)
  "NIL if CLIENT connects, else the CONNACK reason code."
  (handler-case (progn (connect client) nil)
    (connection-refused (e) (condition-reason-code e))))

(test deep-topics-do-not-crash
  ;; Matching once recursed per level and exhausted the stack.
  (with-test-broker (:max-topic-levels nil)
    (let ((topic (deep-topic 30000)))
      (with-test-client (c :client-id "deep")
        (is (equal '(0) (subscribe c topic)))
        (is (eql 0 (publish c topic "x" :qos 1)))
        (is (equal '("x") (payloads (receive-all c))))))))

(test max-topic-levels
  (with-test-broker (:max-topic-levels 4)
    (with-test-client (c :client-id "c")
      (is (equal '(0 #x97 #x97) (subscribe c (list "a/b/c/d" "a/b/c/d/e" "$share/g/a/b/c/d/e"))))
      (is (eql #x97 (publish-code c "a/b/c/d/e" "x")))
      (publish c "a/b/c/d/e" "dropped")
      (is (eql 0 (publish-code c "a/b/c/d" "kept")))
      (is (equal '("kept") (payloads (receive-all c))))
      (is (eql #x97 (connect-code (test-client :client-id "w"
                                               :will '(:topic "w/1/2/3/4" :payload "x"))))))))

(test max-connections
  (with-test-broker (:max-connections 2)
    (with-test-client (a :client-id "a")
      (with-test-client (b :client-id "b")
        (is (eql #x97 (connect-code (test-client :client-id "c"))))
        ;; Taking over a connection does not add one.
        (let ((a2 (test-client :client-id "a")))
          (is (null (connect-code a2)))
          (disconnect a2)))
      ;; The takeover closed A's first connection; B and A2 have left.
      (is (wait-until (lambda () (null (broker-clients *broker*)))))
      (let ((c (test-client :client-id "c")))
        (is (null (connect-code c)))
        (disconnect c)))))

(test max-sessions
  (with-test-broker (:max-sessions 2)
    (let ((a (test-client :client-id "a" :session-expiry-interval 300)))
      (connect a)
      (disconnect a)
      (with-test-client (b :client-id "b")
        (is (eql #x97 (connect-code (test-client :client-id "c"))))
        ;; An existing session can always be resumed.
        (is (null (connect-code a)))
        (disconnect a)
        (broker-delete-session *broker* "a")
        (let ((c (test-client :client-id "c")))
          (is (null (connect-code c)))
          (disconnect c))))))

(test max-subscriptions
  (with-test-broker (:max-subscriptions 2)
    (with-test-client (c :client-id "c")
      (is (equal '(0 0 #x97) (subscribe c (list "a" "b" "c"))))
      (is (equal '(1) (subscribe c "a" :qos 1)) "replacing a subscription is allowed")
      (unsubscribe c "b")
      (is (equal '(0) (subscribe c "c"))))))

(test max-retained-messages
  (with-test-broker (:max-retained-messages 2)
    (with-test-client (s :client-id "s")
      (subscribe s "r/#")
      (with-test-client (c :client-id "c")
        (is (eql 0 (publish-code c "r/1" "1" :retain t)))
        (is (eql 0 (publish-code c "r/2" "2" :retain t)))
        (is (eql #x97 (publish-code c "r/3" "3" :retain t)))
        (is (eql 0 (publish-code c "r/3" "3")) "not retained, so not limited")
        (is (eql 0 (publish-code c "r/1" "1b" :retain t)) "replacing is allowed")
        (publish c "r/2" "" :retain t :qos 1)
        (is (eql 0 (publish-code c "r/3" "3b" :retain t)))
        (is (equal '("1" "2" "3" "1b" "" "3b") (payloads (receive-all s))))
        ;; A will is still published when its retained copy cannot be kept.
        (let ((w (test-client :client-id "w"
                              :will '(:topic "r/4" :payload "will" :retain t))))
          (connect w)
          (kill-connection w)
          (is (equal '("will") (payloads (receive-all s :timeout 2))))
          (ignore-errors (disconnect w)))
        (is (equal '("r/1" "r/3") (mapcar #'message-topic (broker-retained-messages *broker*))))
        (broker-publish *broker* "r/5" "admin" :retain t)
        (is (= 3 (broker-retained-count *broker*)) "BROKER-PUBLISH is not limited")))))

(test max-publish-rate
  (with-test-broker (:max-publish-rate 20)
    (let ((reason nil))
      (with-test-client (slow :client-id "slow")
        (dotimes (i 10)
          (publish slow "t" "x")
          (sleep 0.1))
        (is (eql #x10 (publish-code slow "t" "x")))
        (is (connectedp slow)))
      (let ((fast (test-client :client-id "fast"
                               :on-disconnect (lambda (c e) (declare (ignore c)) (setf reason e)))))
        (connect fast)
        (ignore-errors (dotimes (i 200) (publish fast "t" "x")))
        (is (wait-until (lambda () reason)))
        (is (typep reason 'disconnected-by-server))
        (is (eql #x96 (condition-reason-code reason)))
        (ignore-errors (disconnect fast))))))

;;; Stalled peers, connection floods and failing hooks

(defun big-payload ()
  (make-array 65536 :element-type '(unsigned-byte 8) :initial-element 1))

(defmacro with-stalled-subscriber ((stream client-id &key (keep-alive 0)) &body body)
  "A raw subscriber to \"big\" that never reads, while a publisher fills its
socket buffers."
  `(with-raw-connection (,stream)
     (raw-connect ,stream :client-id ,client-id :keep-alive ,keep-alive)
     (raw-send ,stream (make-instance 'subscribe-packet :id 1
                                      :subscriptions (list (make-subscription "big"))))
     (raw-read ,stream)
     (with-test-client (p :client-id "publisher")
       (dotimes (i 300) (publish p "big" (big-payload)))
       ,@body)))

(test keep-alive-closes-stalled-subscriber
  ;; Its writer is blocked, so the DISCONNECT queued at the keep-alive
  ;; timeout cannot go out; the connection is closed anyway (MQTT-3.1.2-22).
  (with-test-broker ()
    (with-stalled-subscriber (s "stalled" :keep-alive 1)
      (is (broker-conn-for *broker* "stalled"))
      (is (wait-until (lambda () (null (broker-conn-for *broker* "stalled"))) :timeout 8)))))

(test write-timeout-closes-non-reading-client
  ;; It keeps pinging, so keep alive never fires, but it never reads.
  (with-test-broker (:write-timeout 1)
    (with-stalled-subscriber (s "deaf" :keep-alive 2)
      (is (wait-until (lambda ()
                        (or (null (broker-conn-for *broker* "deaf"))
                            (progn (ignore-errors
                                    (raw-send s (make-instance 'pingreq-packet)))
                                   nil)))
                      :timeout 8 :interval 0.5)))))

(test max-pending-connections
  (with-test-broker (:max-pending-connections 3)
    (let ((socks (loop repeat 3
                       collect (usocket:socket-connect "127.0.0.1" *port*
                                                       :element-type '(unsigned-byte 8)))))
      (unwind-protect
           (progn
             (is (wait-until (lambda () (= 3 (broker-pending-count *broker*)))))
             ;; Beyond the limit, connections are closed at once.
             (with-raw-connection (s)
               (is (member (raw-read s) '(nil :closed))))
             (signals connection-lost
               (connect (test-client :client-id "late" :connect-timeout 5))))
        (mapc #'usocket:socket-close socks))
      (is (wait-until (lambda () (zerop (broker-pending-count *broker*)))))
      (with-test-client (c :client-id "c")
        (is (connectedp c))
        (is (zerop (broker-pending-count *broker*)))))))

(test failing-hooks-answer-unspecified-error
  (flet ((boom (&rest args) (declare (ignore args)) (error "hook bug")))
    (with-test-broker (:authenticate (lambda (id user pass)
                                       (declare (ignore user pass))
                                       (if (equal id "bad") (error "hook bug") t))
                       :authorize-publish (lambda (id user topic qos retain)
                                            (declare (ignore id user qos retain))
                                            (if (equal topic "bad") (error "hook bug") t))
                       :authorize-subscribe (lambda (id user filter qos)
                                              (declare (ignore id user qos))
                                              (if (equal filter "bad") (error "hook bug") t)))
      (is (eql #x80 (connect-code (test-client :client-id "bad"))))
      (is (eql #x80 (connect-code (test-client :client-id "w"
                                               :will '(:topic "bad" :payload "x")))))
      (with-test-client (c :client-id "c")
        (is (eql #x80 (publish-code c "bad" "x")))
        (is (equal '(#x80 0) (subscribe c '("bad" "good"))))
        (is (connectedp c) "a failing hook does not cost the client its connection")))
    (with-test-broker (:enhanced-authenticate #'boom)
      (is (eql #x80 (connect-code (test-client :client-id "e" :authentication-method "M")))))))

;;; Statistics

(defun stat (key) (getf (broker-stats *broker*) key))

(test broker-stats-counts
  (with-test-broker (:authenticate (lambda (id user pass)
                                     (declare (ignore user pass))
                                     (not (equal id "refused")))
                     :max-subscriptions 2)
    (is (eql 0 (stat :clients)))
    (is (eql #x86 (connect-code (test-client :client-id "refused"))))
    (with-test-client (c :client-id "c" :maximum-packet-size 200)
      (is (equal '(1 1 #x97) (subscribe c '("t" "big" "third") :qos 1)))
      (dotimes (i 3) (publish c "t" "hello" :qos 1))
      (is (= 3 (length (receive-all c))))
      (broker-publish *broker* "big" (make-string 500 :initial-element #\x))
      (broker-publish *broker* "kept" "x" :retain t)
      (is (wait-until (lambda () (eql 3 (stat :messages-sent)))))
      (let ((s (broker-stats *broker*)))
        (is (eql 1 (getf s :clients)))
        (is (eql 0 (getf s :pending-connections)))
        (is (eql 1 (getf s :sessions)))
        (is (eql 2 (getf s :subscriptions)))
        (is (eql 1 (getf s :retained-messages)))
        (is (eql 2 (getf s :connections-accepted)))
        (is (eql 1 (getf s :connects)))
        (is (eql 1 (getf s :connects-refused)))
        (is (eql 3 (getf s :messages-received)))
        (is (eql 1 (getf s :messages-dropped)) "too big for the client's maximum packet size")
        (is (eql 1 (getf s :quota-refusals)))
        (is (eql 0 (getf s :protocol-errors)))
        ;; CONNECT x2, SUBSCRIBE, 3 PUBLISH, 3 PUBACK.
        (is (eql 9 (getf s :packets-received)))
        (is (< 100 (getf s :bytes-received) 400))
        (is (plusp (getf s :bytes-sent)))
        (is (<= 0 (getf s :uptime)))))))

(test sys-topics
  (with-test-broker (:sys-interval 1)
    (with-test-client (c :client-id "monitor")
      (subscribe c "#")
      (subscribe c "$SYS/broker/clients")
      ;; $SYS is republished every second, so collect for a fixed time.
      (let ((ms (loop with deadline = (+ (get-internal-real-time)
                                         (* 2.5 internal-time-units-per-second))
                      for m = (receive-message c :timeout 0.2)
                      when m collect m
                      until (> (get-internal-real-time) deadline))))
        (is (every (lambda (m) (equal "$SYS/broker/clients" (message-topic m))) ms)
            "# does not match $SYS topics (4.7.2)")
        (is (member "1" (payloads ms) :test #'equal)))
      (is (find "$SYS/broker/bytes-sent" (broker-retained-messages *broker* "$SYS/#")
                :key #'message-topic :test #'equal)))))

(test default-maximum-packet-size
  (with-test-broker ()
    (with-test-client (c :client-id "c")
      (is (eql 1048576 (client-server-property c :maximum-packet-size)))
      (signals packet-too-large
        (publish c "t" (make-array 1100000 :element-type '(unsigned-byte 8)))))))

(test listeners-added-and-removed-at-run-time
  (with-test-broker ()
    (let* ((first-listener (find-broker-listener *broker* *port*))
           (l (add-broker-listener *broker* :host "127.0.0.1" :port 0))
           (port (listener-port l)))
      (is (equal (list first-listener l) (broker-listeners *broker*)))
      (is (eq l (find-broker-listener *broker* port)))
      (is (equal "127.0.0.1" (listener-host l)))
      (is (null (listener-tls l)))
      (with-test-client (sub :client-id "on-first")
        (subscribe sub "added/#" :qos 1)
        (let ((c (make-client :host "127.0.0.1" :port port :client-id "on-added")))
          (connect c)
          (unwind-protect
               (progn
                 (publish c "added/1" "one" :qos 1)
                 (is (equal '("one") (payloads (receive-all sub))))
                 (is (eq l (remove-broker-listener *broker* port)))
                 (is (equal (list first-listener) (broker-listeners *broker*)))
                 (signals mqtt-error (find-broker-listener *broker* port))
                 (signals mqtt-error (remove-broker-listener *broker* port))
                 ;; No longer accepting...
                 (signals error (connect (make-client :host "127.0.0.1" :port port
                                                      :client-id "too-late"
                                                      :connect-timeout 2)))
                 ;; ...but the connection it accepted continues.
                 (is (connectedp c))
                 (publish c "added/2" "two" :qos 1)
                 (is (equal '("two") (payloads (receive-all sub)))))
            (disconnect c))))
      ;; The remaining listener still accepts.
      (with-test-client (c :client-id "after-removal")
        (is (connectedp c))))))

(test add-listener-needs-running-broker
  (let ((b (make-broker :listeners '((:host "127.0.0.1" :port 0)))))
    (signals mqtt-error (add-broker-listener b :host "127.0.0.1" :port 0))
    (start-broker b)
    (stop-broker b)
    (is (null (broker-listeners b)))
    (signals mqtt-error (add-broker-listener b :host "127.0.0.1" :port 0))))

;;; Scaling: subscribers that get the same PUBLISH share one encoding, and a
;;; connection's writer sends what has queued up together.

(defun raw-subscriber (port client-id subscriptions &optional properties)
  "A raw connection subscribed to SUBSCRIPTIONS. Returns the socket."
  (let* ((sock (usocket:socket-connect "127.0.0.1" port :element-type '(unsigned-byte 8)))
         (s (usocket:socket-stream sock)))
    (raw-connect s :client-id client-id)
    (raw-send s (make-instance 'subscribe-packet :id 1 :subscriptions subscriptions
                                                 :properties properties))
    (raw-read s)
    sock))

(defun raw-publishes (sock n)
  "Read N PUBLISH packets from SOCK, acknowledging QoS 1, or fewer if it ends."
  (let ((s (usocket:socket-stream sock)))
    (loop repeat n
          for p = (loop for p = (raw-read s)
                        until (or (member p '(nil :closed)) (typep p 'publish-packet))
                        finally (return p))
          while (typep p 'publish-packet)
          do (when (= 1 (packet-qos p))
               (raw-send s (make-instance 'puback-packet :id (packet-id p))))
          collect p)))

(test shared-encoding-keeps-per-subscriber-fields
  ;; One PUBLISH to four subscribers whose copies differ in QoS, packet
  ;; identifier, retain flag (Retain As Published, 3.8.3.1) and subscription
  ;; identifiers (3.3.4): each gets its own fields although the encoding is
  ;; shared.
  (with-test-broker ()
    (let ((socks '()))
      (unwind-protect
           (let ((a (raw-subscriber *port* "a" (list (make-subscription "t/#" :qos 1)
                                                     (make-subscription "warm" :qos 1))
                                    '(:subscription-identifiers (5))))
                 (b (raw-subscriber *port* "b" (list (make-subscription
                                                      "t/#" :qos 1 :retain-as-published t))))
                 (c (raw-subscriber *port* "c" (list (make-subscription "t/#" :qos 0))))
                 (d (raw-subscriber *port* "d" (list (make-subscription "t/#" :qos 1))
                                    '(:subscription-identifiers (7)))))
             (setf socks (list a b c d))
             (with-test-client (pub :client-id "pub")
               ;; Two messages put A's packet identifiers ahead of the others'.
               (publish pub "warm" "1" :qos 1)
               (publish pub "warm" "2" :qos 1)
               (is (equal '(1 2) (mapcar #'packet-id (raw-publishes a 2))))
               (publish pub "t/x" "m" :qos 1 :retain t)
               (destructuring-bind (pa pb pc pd)
                   (mapcar (lambda (sock) (first (raw-publishes sock 1))) (list a b c d))
                 (dolist (p (list pa pb pc pd))
                   (is (equal "t/x" (packet-topic p)))
                   (is (equalp (utf8-encode "m") (packet-payload p))))
                 (is (= 1 (packet-qos pa)))
                 (is (= 3 (packet-id pa)))
                 (is (not (packet-retain pa)))
                 (is (equal '(5) (getf (packet-properties pa) :subscription-identifiers)))
                 (is (= 1 (packet-qos pb)))
                 (is (= 1 (packet-id pb)))
                 (is-true (packet-retain pb))
                 (is (null (getf (packet-properties pb) :subscription-identifiers)))
                 (is (= 0 (packet-qos pc)))
                 (is (null (packet-id pc)))
                 (is (not (packet-retain pc)))
                 (is (= 1 (packet-qos pd)))
                 (is (= 1 (packet-id pd)))
                 (is (equal '(7) (getf (packet-properties pd) :subscription-identifiers))))))
        (dolist (sock socks) (ignore-errors (usocket:socket-close sock)))))))

(test shared-encoding-is-shared
  ;; Routing one message to two QoS 0 subscribers queues the same octets
  ;; twice; QoS 1 subscribers get copies carrying their own identifiers.
  (let ((broker (make-broker)))
    (flet ((fake (client-id qos)
             (let ((session (mqtt5::make-session client-id))
                   (conn (make-instance 'mqtt5::broker-connection
                                        :broker broker :transport nil :connect-deadline 0))
                   (entry (mqtt5::make-sub-entry (make-subscription "s/#" :qos qos)
                                                 "s/#" nil nil)))
               (setf (mqtt5::conn-state conn) :connected
                     (mqtt5::conn-session conn) session
                     (mqtt5::session-connection session) conn
                     (gethash client-id (broker-sessions broker)) session
                     (gethash "s/#" (session-subscriptions session)) entry)
               (trie-insert (mqtt5::broker-trie broker) "s/#" client-id entry)
               (when (= qos 1) (setf (mqtt5::session-next-packet-id session) 40))
               conn))
           (queued (conn) (mqtt5::mailbox-drain (conn-outbox conn))))
      (let ((q0a (fake "q0a" 0)) (q0b (fake "q0b" 0)) (q1a (fake "q1a" 1)) (q1b (fake "q1b" 1)))
        (setf (mqtt5::session-next-packet-id (mqtt5::conn-session q1b)) 7)
        (with-broker-lock (broker)
          (mqtt5::publish-stored broker (mqtt5::make-stored-message
                                         (make-message :topic "s/1" :payload "p" :qos 1))))
        (let ((a (first (queued q0a))) (b (first (queued q0b)))
              (c (first (queued q1a))) (d (first (queued q1b))))
          (is (eq a b))
          (is (not (eq c d)))
          (is (= 41 (packet-id (decode-packet-octets c))))
          (is (= 8 (packet-id (decode-packet-octets d))))
          (is (equal "s/1" (packet-topic (decode-packet-octets d)))))))))

(test writer-sends-queued-packets-in-order
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "w")
      (let* ((conn (broker-conn-for *broker* "w"))
             (tr (conn-transport conn)))
        ;; While the writer cannot send, its queue builds up; then it sends
        ;; the lot together, packets and pre-encoded octets alike, in order.
        (bt:with-lock-held ((mqtt5::transport-send-lock tr))
          (dotimes (i 20)
            (let ((p (make-instance 'publish-packet :topic "w" :payload (format nil "~d" i))))
              (mqtt5::conn-send conn (if (evenp i) p (encode-packet p)))))
          (sleep 0.1))
        (is (equal (loop for i below 20 collect (format nil "~d" i))
                   (loop repeat 20
                         collect (let ((p (raw-read s)))
                                   (and (typep p 'publish-packet)
                                        (utf8-decode (packet-payload p)))))))
        ;; Packets queued before a close go out before the DISCONNECT.
        (bt:with-lock-held ((mqtt5::transport-send-lock tr))
          (mqtt5::conn-send conn (make-instance 'pingresp-packet))
          (mqtt5::conn-close conn #x98)
          (sleep 0.1))
        (is (typep (raw-read s) 'pingresp-packet))
        (let ((p (raw-read s)))
          (is (typep p 'disconnect-packet))
          (is (eql #x98 (and (typep p 'disconnect-packet) (packet-reason-code p)))))
        (is (member (raw-read s) '(nil :closed)))))))

(defclass gate-store (store)
  ((pending :initform nil :accessor gate-pending)
   (durable :initform 0 :accessor gate-durable))
  (:documentation "A store whose durability the test controls."))

(defmethod store-pending-lsn ((s gate-store)) (gate-pending s))
(defmethod store-append ((s gate-store) record) (declare (ignore record)) 0)
(defmethod store-wait ((s gate-store) lsn)
  (loop repeat 500
        until (>= (gate-durable s) lsn)
        do (sleep 0.01))
  (>= (gate-durable s) lsn))

(test writer-holds-gated-packets
  ;; A packet sent while a store record is not yet durable waits for it, as
  ;; does everything queued after it; what was queued before goes out.
  (with-test-broker ()
    (with-raw-connection (s)
      (raw-connect s :client-id "g")
      (let* ((conn (broker-conn-for *broker* "g"))
             (tr (conn-transport conn))
             (store (make-instance 'gate-store)))
        (flet ((send (name)
                 (mqtt5::conn-send conn (make-instance 'publish-packet :topic name)))
               (next-topic ()
                 (let ((p (raw-read s))) (and (typep p 'publish-packet) (packet-topic p)))))
          (setf (slot-value *broker* 'mqtt5::store) store)
          (unwind-protect
               (progn
                 (bt:with-lock-held ((mqtt5::transport-send-lock tr))
                   (send "ready")
                   (setf (gate-pending store) 1)
                   (send "gated")
                   (setf (gate-pending store) nil)
                   (send "after"))
                 (is (equal "ready" (next-topic)))
                 (sleep 0.3)
                 (is (not (listen s)) "nothing passes the record that is not durable")
                 (setf (gate-durable store) 1)
                 (is (equal "gated" (next-topic)))
                 (is (equal "after" (next-topic))))
            (setf (slot-value *broker* 'mqtt5::store) nil)))))))

;; Subscribers that take topic aliases and subscribers that do not get the
;; same messages: the shared encoding goes to the latter unchanged, and the
;; former get the alias, each with its own packet identifiers (3.3.2.3.4).
(test shared-encoding-with-topic-aliases
  (with-test-broker ()
    (let ((socks '()))
      (unwind-protect
           (let* ((plain (raw-subscriber *port* "plain" (list (make-subscription "al/#" :qos 1))))
                  (q0 (raw-subscriber *port* "q0" (list (make-subscription "al/#" :qos 0))))
                  (aliased (usocket:socket-connect "127.0.0.1" *port*
                                                   :element-type '(unsigned-byte 8)))
                  (s (usocket:socket-stream aliased)))
             (setf socks (list plain q0 aliased))
             (raw-connect s :client-id "aliased" :properties '(:topic-alias-maximum 4))
             (raw-send s (make-instance 'subscribe-packet
                                        :id 1 :subscriptions (list (make-subscription "al/#"
                                                                                      :qos 1))))
             (raw-read s)
             (dotimes (i 3)
               (broker-publish *broker* "al/topic" (format nil "m~d" i) :qos 1))
             (let ((ps (raw-publishes plain 3))
                   (pa (raw-publishes aliased 3))
                   (p0 (raw-publishes q0 3)))
               (is (equal '("al/topic" "al/topic" "al/topic") (mapcar #'packet-topic ps)))
               (is (equal '("al/topic" "al/topic" "al/topic") (mapcar #'packet-topic p0)))
               (is (equal '("al/topic" "" "") (mapcar #'packet-topic pa)))
               (is (equal '(1 1 1) (mapcar (lambda (p) (getf (packet-properties p) :topic-alias))
                                           pa)))
               (is (equal '(nil nil nil)
                          (mapcar (lambda (p) (getf (packet-properties p) :topic-alias)) ps)))
               (is (equal '(1 2 3) (mapcar #'packet-id ps)))
               (is (equal '(1 2 3) (mapcar #'packet-id pa)))
               (is (equal '(nil nil nil) (mapcar #'packet-id p0)))
               (dolist (l (list ps pa p0))
                 (is (equal '("m0" "m1" "m2")
                            (mapcar (lambda (p) (utf8-decode (packet-payload p))) l))))))
        (dolist (sock socks) (ignore-errors (usocket:socket-close sock)))))))
