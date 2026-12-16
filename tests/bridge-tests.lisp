;;;; bridge-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Bridges between two in-process brokers, and to mosquitto.

(in-package #:mqtt5/tests)

(def-suite bridge :in mqtt5 :description "Bridging brokers")
(in-suite bridge)

;;; ------------------------------------------------------------------
;;; Helpers

(defun collect-on (broker filter)
  "Collect the messages BROKER publishes on FILTER, through an in-process
subscription. Returns a function of no arguments giving them, oldest first."
  (let ((lock (bt:make-lock)) (got '()))
    (broker-subscribe broker filter
                      (lambda (m) (bt:with-lock-held (lock) (push m got)))
                      :retained nil)
    (lambda () (bt:with-lock-held (lock) (reverse got)))))

(defun bridge-ready-p (bridge)
  "Connected, and subscribed at the remote broker."
  (and (eq (bridge-state bridge) :connected)
       (mqtt5::bridge-subscribed bridge)))

(defmacro with-bridged-brokers ((local remote bridge-name &key topics bridge-args
                                                               local-args remote-args)
                                &body body)
  "Run BODY with a REMOTE broker and a LOCAL broker bridged to it by a bridge
called BRIDGE-NAME, once the bridge is ready."
  `(with-broker (,remote :listeners '((:host "127.0.0.1" :port 0)) ,@remote-args)
     (with-broker (,local :listeners '((:host "127.0.0.1" :port 0))
                          :bridges (list (list ,bridge-name
                                               :host "127.0.0.1"
                                               :port (broker-listener-port ,remote)
                                               :client-id ,bridge-name
                                               :topics ,topics
                                               ,@bridge-args))
                          ,@local-args)
       (is-true (wait-until (lambda () (bridge-ready-p (broker-bridge ,local ,bridge-name)))))
       ,@body)))

(defun topics-of (messages) (mapcar #'message-topic messages))

;;; ------------------------------------------------------------------
;;; Configuration

(test bridge-rule-parsing
  (let ((r (mqtt5::parse-bridge-rule '("t/#" :direction :both :qos 1
                                       :local-prefix "site/" :remote-prefix "hq/s1/"))))
    (is (equal "site/t/#" (mqtt5::bridge-rule-local-filter r)))
    (is (equal "hq/s1/t/#" (mqtt5::bridge-rule-remote-filter r))))
  (let ((r (mqtt5::parse-bridge-rule "a/+")))
    (is (eq :out (mqtt5::bridge-rule-direction r)))
    (is (= 0 (mqtt5::bridge-rule-qos r))))
  ;; mosquitto's empty pattern: the prefixes are the topics.
  (let ((r (mqtt5::parse-bridge-rule '("" :local-prefix "here/t" :remote-prefix "there/t"))))
    (is (equal "there/t" (mqtt5::swap-prefix "here/t" "here/t" "there/t")))
    (is (equal "here/t" (mqtt5::bridge-rule-local-filter r))))
  (dolist (bad '(("a" :direction :sideways) ("a" :qos 3) ("#" :local-prefix "x/+/")
                 ("a/#/b") ("$share/g/a" :direction :in) (nil)))
    (signals mqtt-error (mqtt5::parse-bridge-rule bad)))
  (signals mqtt-error (make-bridge "b" :topics '("a")))          ; no host
  (signals mqtt-error (make-bridge "" :host "h"))
  (signals mqtt-error (make-broker :bridges '(("b" :host "h") ("b" :host "i")))))

(test bridge-prefix-swap
  (is (equal "hq/a/b" (mqtt5::swap-prefix "site/a/b" "site/" "hq/")))
  (is (equal "a/b" (mqtt5::swap-prefix "site/a/b" "site/" "")))
  (is (equal "x/a" (mqtt5::swap-prefix "a" "" "x/")))
  ;; "site/#" matches "site" too.
  (is (equal "hq" (mqtt5::swap-prefix "site" "site/" "hq/")))
  (is (null (mqtt5::swap-prefix "other" "site/" "hq/")))
  (is (null (mqtt5::swap-prefix "site" "site/" ""))))

;;; ------------------------------------------------------------------
;;; Forwarding

(test bridge-out
  (with-bridged-brokers (local remote "out" :topics '(("out/#" :qos 1)))
    (let ((got (collect-on remote "#")))
      (let ((*port* (broker-listener-port local)))
        (with-test-client (c :client-id "local-pub")
          (publish c "out/a" "one" :qos 1
                                   :properties '(:user-properties (("k" . "v"))
                                                 :content-type "text/plain"
                                                 :response-topic "reply/here"
                                                 :correlation-data "corr"
                                                 :payload-format-indicator 1
                                                 :message-expiry-interval 100))
          (publish c "other/a" "not bridged" :qos 1)))
      (is-true (wait-until (lambda () (funcall got))))
      (sleep 0.3)
      (let ((ms (funcall got)))
        (is (equal '("out/a") (topics-of ms)))
        (let ((m (first ms)))
          (is (equal "one" (message-payload-string m)))
          (is (= 1 (message-qos m)))
          (is (equal '(("k" . "v")) (message-user-properties m)))
          (is (equal "text/plain" (message-property m :content-type)))
          (is (equal "reply/here" (message-property m :response-topic)))
          (is (equalp (map 'vector #'char-code "corr") (message-property m :correlation-data)))
          (is (eql 1 (message-property m :payload-format-indicator)))
          (is (<= 98 (message-property m :message-expiry-interval) 100))
          (is (null (message-property m :topic-alias)))))
      (let ((status (bridge-status (broker-bridge local "out"))))
        (is (eq :connected (getf status :state)))
        (is (= 1 (getf status :messages-out)))
        (is (= 1 (getf status :connects)))
        (is (equal "out" (getf status :client-id)))))))

(test bridge-in
  (with-bridged-brokers (local remote "in" :topics '(("in/#" :direction :in :qos 2)))
    (let ((got (collect-on local "#"))
          (back (collect-on remote "#")))
      (let ((*port* (broker-listener-port remote)))
        (with-test-client (c :client-id "remote-pub")
          (publish c "in/a" "q2" :qos 2 :properties '(:user-properties (("x" . "y"))))
          (publish c "in/b" "q0")
          (publish c "elsewhere" "no" :qos 1)))
      (is-true (wait-until (lambda () (= 2 (length (funcall got))))))
      (sleep 0.3)
      (let ((ms (funcall got)))
        (is (equal '("in/a" "in/b") (topics-of ms)))
        (is (= 2 (message-qos (first ms))))
        (is (equal '(("x" . "y")) (message-user-properties (first ms))))
        (is (null (message-property (first ms) :subscription-identifiers))))
      ;; Only :in, so nothing goes back out.
      (is (equal '("in/a" "in/b" "elsewhere") (topics-of (funcall back))))
      (is (= 2 (getf (bridge-status (broker-bridge local "in")) :messages-in))))))

(test bridge-qos-is-the-lower
  (with-bridged-brokers (local remote "qos" :topics '(("q/#" :direction :both :qos 1)))
    (let ((*port* (broker-listener-port remote)))
      (with-test-client (sub :client-id "remote-sub")
        (subscribe sub "q/#" :qos 2)
        (broker-publish local "q/two" "2" :qos 2)
        (broker-publish local "q/zero" "0" :qos 0)
        (let ((ms (receive-all sub)))
          (is (equal '("q/two" "q/zero") (topics-of ms)))
          (is (equal '(1 0) (mapcar #'message-qos ms))))))))

(test bridge-prefix-remapping
  (with-bridged-brokers (local remote "pfx"
                         :topics '(("#" :direction :both :qos 1
                                    :local-prefix "site/" :remote-prefix "hq/site1/")))
    (let ((at-remote (collect-on remote "#"))
          (at-local (collect-on local "#")))
      (broker-publish local "site/temp" "20" :qos 1)
      (broker-publish local "unprefixed" "no" :qos 1)
      (is-true (wait-until (lambda () (member "hq/site1/temp" (topics-of (funcall at-remote))
                                              :test #'equal))))
      (broker-publish remote "hq/site1/cmd" "go" :qos 1)
      (broker-publish remote "hq/site2/cmd" "not ours" :qos 1)
      (is-true (wait-until (lambda () (member "site/cmd" (topics-of (funcall at-local))
                                              :test #'equal))))
      (sleep 0.3)
      (is (equal '("hq/site1/temp" "hq/site1/cmd" "hq/site2/cmd")
                 (topics-of (funcall at-remote))))
      (is (equal '("site/temp" "unprefixed" "site/cmd") (topics-of (funcall at-local)))))))

(test bridge-both-without-loops
  (with-bridged-brokers (local remote "loop" :topics '(("chat/#" :direction :both :qos 1)))
    (let ((at-remote (collect-on remote "#"))
          (at-local (collect-on local "#")))
      ;; Through clients as well, so No Local at the remote broker is what
      ;; stops the echo there.
      (let ((*port* (broker-listener-port local)))
        (with-test-client (c :client-id "local-client")
          (publish c "chat/from-local" "hi" :qos 1)))
      (let ((*port* (broker-listener-port remote)))
        (with-test-client (c :client-id "remote-client")
          (publish c "chat/from-remote" "hello" :qos 1)))
      (is-true (wait-until (lambda () (= 2 (length (funcall at-remote))))))
      (is-true (wait-until (lambda () (= 2 (length (funcall at-local))))))
      (sleep 1)
      (is (equal '("chat/from-local" "chat/from-remote")
                 (sort (topics-of (funcall at-remote)) #'string<)))
      (is (equal '("chat/from-local" "chat/from-remote")
                 (sort (topics-of (funcall at-local)) #'string<)))
      (let ((status (bridge-status (broker-bridge local "loop"))))
        (is (= 1 (getf status :messages-out)))
        (is (= 1 (getf status :messages-in)))))))

(test bridge-overlapping-rules-forward-once
  (with-bridged-brokers (local remote "overlap"
                         :topics '(("a/#" :qos 1) ("a/b" :qos 0) ("#" :direction :in)))
    (let ((at-remote (collect-on remote "#")))
      (broker-publish local "a/b" "x" :qos 1)
      (is-true (wait-until (lambda () (funcall at-remote))))
      (sleep 0.5)
      (is (equal '("a/b") (topics-of (funcall at-remote))))
      ;; Forwarded by the first rule, at QoS 1.
      (is (= 1 (message-qos (first (funcall at-remote))))))))

(test bridge-retained
  (with-broker (remote :listeners '((:host "127.0.0.1" :port 0)))
    (with-broker (local :listeners '((:host "127.0.0.1" :port 0)))
      ;; Retained before the bridge exists, on both sides.
      (broker-publish local "r/local-old" "L" :qos 1 :retain t)
      (broker-publish remote "r/remote-old" "R" :qos 1 :retain t)
      (let ((b (broker-add-bridge local (list "ret" :host "127.0.0.1"
                                              :port (broker-listener-port remote)
                                              :client-id "ret"
                                              :topics '(("r/#" :direction :both :qos 1))))))
        (is-true (wait-until (lambda () (bridge-ready-p b))))
        (flet ((retained (broker)
                 (sort (mapcar (lambda (m) (cons (message-topic m) (message-payload-string m)))
                               (broker-retained-messages broker "r/#"))
                       #'string< :key #'car)))
          (is-true (wait-until (lambda () (= 2 (length (retained remote))))))
          (is-true (wait-until (lambda () (= 2 (length (retained local))))))
          ;; Live retained messages, and a deletion, in both directions.
          (broker-publish local "r/local-new" "L2" :qos 1 :retain t)
          (broker-publish remote "r/remote-new" "R2" :qos 1 :retain t)
          (broker-publish local "r/remote-old" "" :qos 1 :retain t)
          (is-true (wait-until (lambda () (equal (retained local) (retained remote)))))
          (sleep 0.3)
          (is (equal '(("r/local-new" . "L2") ("r/local-old" . "L") ("r/remote-new" . "R2"))
                     (retained local)))
          (is (equal (retained local) (retained remote)))
          ;; A non-retained publish is not retained on the far side.
          (broker-publish remote "r/plain" "p" :qos 1)
          (sleep 0.3)
          (is (null (assoc "r/plain" (retained local) :test #'equal))))))))

(test bridge-survives-remote-restart
  ;; The remote broker on a fixed port, so it can come back on it. The bridge
  ;; starts before the remote broker is up at all.
  (let* ((port (free-port))
         (remote (make-broker :listeners (list (list :host "127.0.0.1" :port port))))
         (got (collect-on remote "#")))
    (with-broker (local :listeners '((:host "127.0.0.1" :port 0))
                        :bridges (list (list "restart" :host "127.0.0.1" :port port
                                             :client-id "restart"
                                             :reconnect-delay 0.1 :max-reconnect-delay 0.5
                                             :topics '(("d/#" :qos 1)))))
      (let ((b (broker-bridge local "restart")))
        (sleep 0.3)
        (is (eq :connecting (bridge-state b)))
        (is-true (getf (bridge-status b) :last-error))
        (broker-publish local "d/0" "before the first connection" :qos 1)
        (start-broker remote)
        (unwind-protect
             (progn
               (is-true (wait-until (lambda () (= 1 (length (funcall got)))) :timeout 10))
               (stop-broker remote)
               (is-true (wait-until (lambda () (eq :reconnecting (bridge-state b)))))
               (loop for i from 1 to 5
                     do (broker-publish local (format nil "d/~d" i) (format nil "m~d" i) :qos 1))
               (sleep 0.5)
               (start-broker remote)
               (is-true (wait-until (lambda () (= 6 (length (funcall got)))) :timeout 10))
               (sleep 0.3)
               (is (equal '("d/0" "d/1" "d/2" "d/3" "d/4" "d/5") (topics-of (funcall got))))
               (is (eq :connected (bridge-state b)))
               (is (<= 2 (getf (bridge-status b) :connects))))
          (stop-broker remote))))))

(test bridge-add-remove-at-runtime
  (with-broker (remote :listeners '((:host "127.0.0.1" :port 0)))
    (with-broker (local :listeners '((:host "127.0.0.1" :port 0)))
      (let ((got (collect-on remote "#"))
            (b (make-bridge "rt" :url (format nil "mqtt://127.0.0.1:~d"
                                              (broker-listener-port remote))
                                 :client-id "rt" :topics '("x/#"))))
        (is (eq :stopped (bridge-state b)))
        (is (eq b (broker-add-bridge local b)))
        (signals mqtt-error (broker-add-bridge local (list "rt" :host "h")))
        (is (equal (list b) (broker-bridges local)))
        (is-true (wait-until (lambda () (eq :connected (bridge-state b)))))
        (is (member "rt" (broker-session-ids remote) :test #'equal))
        (broker-publish local "x/1" "a")
        (is-true (wait-until (lambda () (funcall got))))
        (is-true (broker-remove-bridge local "rt"))
        (is (null (broker-remove-bridge local "rt")))
        (is (eq :stopped (bridge-state b)))
        (is (null (broker-bridges local)))
        (is (null (broker-clients remote)))
        (broker-publish local "x/2" "b")
        (sleep 0.3)
        (is (equal '("x/1") (topics-of (funcall got))))))))

(test bridge-stops-with-broker
  (with-broker (remote :listeners '((:host "127.0.0.1" :port 0)))
    (let ((local (make-broker :listeners '((:host "127.0.0.1" :port 0))
                              :bridges (list (list "life" :host "127.0.0.1"
                                                   :port (broker-listener-port remote)
                                                   :client-id "life" :topics '("#"))))))
      (is (eq :stopped (bridge-state (broker-bridge local "life"))))
      (start-broker local)
      (unwind-protect
           (is-true (wait-until (lambda () (eq :connected (bridge-state (broker-bridge local "life"))))))
        (stop-broker local))
      (is (eq :stopped (bridge-state (broker-bridge local "life"))))
      (is-true (wait-until (lambda () (null (broker-clients remote))))))))

;;; ------------------------------------------------------------------
;;; Mosquitto

(test bridge-to-mosquitto
  (if (not (program-available-p "mosquitto"))
      (skip "mosquitto is not installed")
      (with-mosquitto (port)
        (with-broker (local :listeners '((:host "127.0.0.1" :port 0))
                            :bridges (list (list "mosq" :host "127.0.0.1" :port port
                                                 :client-id "lisp-bridge"
                                                 :topics '(("interop/#" :direction :both :qos 1
                                                            :local-prefix "local/")))))
          (let ((b (broker-bridge local "mosq"))
                (at-local (collect-on local "#")))
            (is-true (wait-until (lambda () (bridge-ready-p b)) :timeout 10))
            (let ((*port* port))
              (with-test-client (sub :client-id "mosq-sub")
                (subscribe sub "interop/#" :qos 1)
                (broker-publish local "local/interop/out" "to mosquitto" :qos 1
                                :properties '(:user-properties (("k" . "v"))))
                (let ((ms (receive-all sub :timeout 1)))
                  (is (equal '("interop/out") (topics-of ms)))
                  (is (equal '(("k" . "v")) (and ms (message-user-properties (first ms))))))
                (publish sub "interop/in" "from mosquitto" :qos 1)
                (is-true (wait-until (lambda () (funcall at-local))))
                (sleep 0.5)
                ;; Nothing echoed in either direction: SUB sees only its own
                ;; message.
                (is (equal '("local/interop/out" "local/interop/in")
                           (topics-of (funcall at-local))))
                (is (equal '("interop/in") (topics-of (receive-all sub :timeout 0.5)))))))))))
