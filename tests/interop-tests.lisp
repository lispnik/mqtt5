;;;; interop-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Interoperability with Eclipse Mosquitto: our client against the mosquitto
;;;; broker, and mosquitto_pub / mosquitto_sub against our broker. Skipped when
;;;; mosquitto is not installed.

(in-package #:mqtt5/tests)

(def-suite interop :in mqtt5 :description "Interoperability with mosquitto")
(in-suite interop)

(defun mosquitto-available-p ()
  (and (program-available-p "mosquitto")
       (program-available-p "mosquitto_pub")
       (program-available-p "mosquitto_sub")))

(test client-against-mosquitto
  (if (not (mosquitto-available-p))
      (skip "mosquitto is not installed")
      (with-mosquitto (port)
        (let ((*port* port))
          (with-test-client (sub :client-id "lisp-sub")
            (subscribe sub '("interop/#" :qos 2 :no-local t) :subscription-identifier 5)
            (with-test-client (pub :client-id "lisp-pub" :auto-topic-alias t)
              (dotimes (i 3)
                (publish pub "interop/x" (format nil "m~d" i) :qos 2
                                                             :properties '(:user-properties (("k" . "v")))))
              (publish sub "interop/x" "own" :qos 1)
              (let ((ms (receive-all sub)))
                (is (equal '("m0" "m1" "m2") (payloads ms)))
                (is (every (lambda (m) (equal '(5) (message-property m :subscription-identifiers))) ms))
                (is (every (lambda (m) (equal '(("k" . "v")) (message-user-properties m))) ms)))))
          ;; Persistent session against mosquitto.
          (let ((c (test-client :client-id "lisp-durable" :session-expiry-interval 300)))
            (connect c)
            (subscribe c "interop/durable" :qos 1)
            (disconnect c))
          (with-test-client (pub :client-id "lisp-pub2")
            (publish pub "interop/durable" "kept" :qos 1))
          (with-test-client (c :client-id "lisp-durable" :clean-start nil :session-expiry-interval 0)
            (is (client-session-present c))
            (is (equal '("kept") (payloads (receive-all c)))))))))

(test client-against-mosquitto-tls
  (if (not (and (mosquitto-available-p) (ensure-pki)))
      (skip "mosquitto or openssl is not installed")
      (with-mosquitto (port :tls t)
        (let ((*port* port))
          (dolist (backend '(:cl+ssl :pure-tls))
            (clear-tls-session-cache)
            (let ((c (make-client :host "localhost" :port port :connect-timeout 10
                                  :client-id (format nil "lisp-~(~a~)" backend)
                                  :tls (make-tls-options :backend backend
                                                         :ca-file (pki-file "ca.crt")
                                                         :certificate (pki-file "client.crt")
                                                         :key (pki-file "client.key")))))
              (connect c)
              (unwind-protect
                   (progn
                     (subscribe c "tls/x" :qos 1)
                     (publish c "tls/x" "via mosquitto" :qos 1)
                     (is (equal '("via mosquitto") (payloads (receive-all c)))
                         "~a client through mosquitto" backend))
                (disconnect c))))))))

(defun run-mosquitto-sub (args)
  "Start mosquitto_sub; returns the process."
  (uiop:launch-program (list* "mosquitto_sub" "-V" "5" args)
                       :output :stream :error-output nil))

(defun process-output-lines (proc)
  (uiop:wait-process proc)
  (let ((out (uiop:process-info-output proc)))
    (loop for line = (read-line out nil) while line collect line)))

(test mosquitto-sub-resolves-outbound-topic-aliases
  ;; mosquitto_sub advertising a Topic Alias Maximum of 2 receives messages on
  ;; three topics, so aliases are both reused and reassigned.
  (if (not (mosquitto-available-p))
      (skip "mosquitto is not installed")
      (with-test-broker ()
        (let* ((topics (loop for i below 9
                             collect (format nil "aliases/topic/~d" (mod i 3))))
               (proc (run-mosquitto-sub (list "-h" "127.0.0.1" "-p" (princ-to-string *port*)
                                              "-t" "aliases/#" "-q" "1" "-C" "9" "-W" "10"
                                              "-D" "connect" "topic-alias-maximum" "2"
                                              "-F" "%t|%p"))))
          (is (wait-until (lambda () (plusp (broker-session-count *broker*)))))
          (sleep 0.2)
          (loop for topic in topics for i from 0
                do (broker-publish *broker* topic (princ-to-string i) :qos 1))
          (let ((lines (process-output-lines proc)))
            (is (equal (loop for topic in topics for i from 0
                             collect (format nil "~a|~d" topic i))
                       lines)
                "mosquitto_sub output: ~s" lines))))))

(test mosquitto-tools-against-broker
  (if (not (mosquitto-available-p))
      (skip "mosquitto is not installed")
      (with-test-broker ()
        (let ((port (princ-to-string *port*)))
          ;; mosquitto_sub receives what our client publishes.
          (let ((proc (run-mosquitto-sub (list "-h" "127.0.0.1" "-p" port "-t" "tools/#"
                                               "-q" "2" "-C" "2" "-W" "10" "-F" "%t|%p|%P|"))))
            (is (wait-until (lambda () (plusp (broker-session-count *broker*)))))
            (sleep 0.2)
            (with-test-client (pub :client-id "lisp-pub")
              (publish pub "tools/a" "hello" :qos 2
                                             :properties '(:user-properties (("who" . "lisp"))))
              (publish pub "tools/b" "world" :qos 1))
            ;; In either order: mosquitto_sub hands a QoS 2 message to its
            ;; callback only at PUBREL, so the QoS 1 message published after
            ;; it can be printed first.
            (let ((lines (process-output-lines proc)))
              (is (equal '("tools/a|hello|who:lisp|" "tools/b|world||")
                         (sort (copy-list lines) #'string<))
                  "mosquitto_sub output: ~s" lines)))
          ;; Our client receives what mosquitto_pub publishes, with properties.
          (with-test-client (sub :client-id "lisp-sub")
            (subscribe sub "tools/in" :qos 2)
            (uiop:run-program (list "mosquitto_pub" "-V" "5" "-h" "127.0.0.1" "-p" port
                                    "-t" "tools/in" "-q" "2" "-m" "from-c"
                                    "-D" "publish" "user-property" "lang" "c"
                                    "-D" "publish" "content-type" "text/plain"))
            (let ((m (receive-message sub :timeout 5)))
              (is (equal "from-c" (and m (message-payload-string m))))
              (is (equal '(("lang" . "c")) (and m (message-user-properties m))))
              (is (equal "text/plain" (and m (message-property m :content-type))))))
          ;; Retained message set by mosquitto_pub, read back by mosquitto_sub.
          (uiop:run-program (list "mosquitto_pub" "-V" "5" "-h" "127.0.0.1" "-p" port
                                  "-t" "tools/retained" "-q" "1" "-r" "-m" "sticky"))
          (is (equal '("sticky")
                     (process-output-lines
                      (run-mosquitto-sub (list "-h" "127.0.0.1" "-p" port "-t" "tools/retained"
                                               "-C" "1" "-W" "5")))))))))

(test mosquitto-tools-against-broker-tls
  (if (not (and (mosquitto-available-p) (ensure-pki)))
      (skip "mosquitto or openssl is not installed")
      (dolist (backend '(:cl+ssl :pure-tls))
        (with-broker (b :listeners (list (list :host "127.0.0.1" :port 0
                                               :tls (make-tls-options
                                                     :backend backend
                                                     :certificate (pki-file "server.crt")
                                                     :key (pki-file "server.key")
                                                     :ca-file (pki-file "ca.crt")
                                                     :verify :required))))
          (let* ((port (princ-to-string (broker-listener-port b)))
                 (tls-args (list "--cafile" (pki-file "ca.crt")
                                 "--cert" (pki-file "client.crt")
                                 "--key" (pki-file "client.key")))
                 (proc (run-mosquitto-sub (append (list "-h" "localhost" "-p" port
                                                        "-t" "secure/#" "-C" "1" "-W" "10")
                                                  tls-args))))
            (is (wait-until (lambda () (plusp (broker-session-count b))) :timeout 5))
            (sleep 0.2)
            (uiop:run-program (append (list "mosquitto_pub" "-V" "5" "-h" "localhost" "-p" port
                                            "-t" "secure/t" "-q" "1" "-m" "tls-ok")
                                      tls-args))
            (is (equal '("tls-ok") (process-output-lines proc))
                "mosquitto tools over TLS to a ~a broker" backend))))))
