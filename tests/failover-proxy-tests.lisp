;;;; failover-proxy-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Client server lists (failover, with Server References, 4.11) and
;;;; connecting through HTTP CONNECT and SOCKS5 proxies, against minimal
;;;; proxies written here.

(in-package #:mqtt5/tests)

(in-suite client)

;;; ------------------------------------------------------------------
;;; Server lists

(test server-list-arguments
  (signals mqtt-error (make-client :host "a" :servers '("mqtt://b")))
  (signals mqtt-error (make-client :url "mqtt://a" :servers '("mqtt://b")))
  (signals mqtt-error (make-client :servers '(("h" 0))))
  (signals mqtt-error (make-client :servers '((:port 1883))))
  (signals mqtt-error (make-client :servers '("ftp://h")))
  (let* ((tls (make-tls-options :verify nil))
         (c (make-client :servers (list "mqtts://u:p%40ss@one:9000" "ws://two/x" '("three")
                                        '(:host "four" :port 1 :tls nil)
                                        "mqtt://five")
                         :tls tls :websocket t)))
    (flet ((at (i)
             (mqtt5::use-server c i)
             (list (mqtt5::client-host c) (client-effective-port c)
                   (mqtt5::client-tls c) (mqtt5::client-websocket-path c))))
      (is (equal (list "one" 9000 tls nil) (at 0)))
      (is (equal '("two" 80 nil "/x") (at 1)))
      (is (equal (list "three" 443 tls "/mqtt") (at 2)))
      (is (equal '("four" 1 nil "/mqtt") (at 3)))
      (is (equal '("five" 1883 nil nil) (at 4)))
      ;; The URL's credentials are used for that server only.
      (mqtt5::use-server c 0)
      (let ((p (mqtt5::build-connect-packet c)))
        (is (equal "u" (connect-username p)))
        (is (equal "p@ss" (utf8-decode (connect-password p)))))
      (mqtt5::use-server c 1)
      (is (null (connect-username (mqtt5::build-connect-packet c)))))))

(test failover-first-server-dead
  (with-test-broker ()
    (let ((c (make-client :servers (list (list "127.0.0.1" (free-port))
                                         (format nil "mqtt://127.0.0.1:~d" *port*))
                          :client-id "failover" :connect-timeout 2)))
      (connect c)
      (is (connectedp c))
      (is (equal (list "127.0.0.1" *port* 1) (multiple-value-list (client-current-server c))))
      (disconnect c)
      ;; A new CONNECT starts again with the first server.
      (connect c)
      (is (= 1 (nth-value 2 (client-current-server c))))
      (disconnect c)))
  ;; With every server down, the last error is signalled, with RETRY-CONNECT.
  (let ((c (make-client :servers (list (list "127.0.0.1" (free-port))
                                       (list "127.0.0.1" (free-port)))
                        :connect-timeout 2))
        (restart nil))
    (handler-case (handler-bind ((error (lambda (e)
                                          (setf restart (find-restart 'retry-connect e)))))
                    (connect c))
      (error () nil))
    (is-true restart)
    (is (= 1 (nth-value 2 (client-current-server c))))))

(test failover-stops-at-final-refusal
  ;; Bad credentials (0x86) would be refused by every server, so CONNECT
  ;; signals at once; Server Unavailable (0x88) moves on to the next server.
  (with-test-broker ()
    (with-fake-server (port s)
        (fake-accept s :reason-code #x86)
      (let ((c (make-client :servers (list (list "127.0.0.1" port) (list "127.0.0.1" *port*))
                            :client-id "creds" :connect-timeout 2)))
        (handler-case (progn (connect c) (fail "connected"))
          (connection-refused (e) (is (= #x86 (condition-reason-code e)))))
        (is (= 0 (broker-session-count *broker*)))))
    (with-fake-server (port s)
        (fake-accept s :reason-code #x88)
      (let ((c (make-client :servers (list (list "127.0.0.1" port) (list "127.0.0.1" *port*))
                            :client-id "busy" :connect-timeout 2)))
        (connect c)
        (is (= *port* (nth-value 1 (client-current-server c))))
        (disconnect c)))))

(test failover-on-reconnect
  ;; The connected server goes away: reconnection tries it, then the next.
  (with-test-broker ()
    (let ((a (make-broker :listeners '((:host "127.0.0.1" :port 0))))
          (connects 0))
      (start-broker a)
      (let ((c (make-client :servers (list (list "127.0.0.1" (broker-listener-port a))
                                           (list "127.0.0.1" *port*))
                            :client-id "mover" :keep-alive 0 :connect-timeout 2
                            :auto-reconnect t :reconnect-delay 0.1
                            :on-connect (lambda (c sp) (declare (ignore c sp)) (incf connects)))))
        (unwind-protect
             (progn
               (connect c)
               (is (= 0 (nth-value 2 (client-current-server c))))
               (stop-broker a)
               (is (wait-until (lambda () (and (connectedp c) (= 2 connects))) :timeout 10))
               (is (equal (list "127.0.0.1" *port* 1)
                          (multiple-value-list (client-current-server c))))
               (subscribe c "t" :qos 1)
               (publish c "t" "after failover" :qos 1)
               (is (equal "after failover"
                          (message-payload-string (receive-message c :timeout 5)))))
          (ignore-errors (disconnect c))
          (ignore-errors (stop-broker a)))))))

(test failover-with-server-reference
  ;; On CONNECT: the first server is down, the second refers us to the broker.
  ;; (The fake server's thread does not see *PORT*'s binding.)
  (with-test-broker ()
    (let ((reference (format nil "127.0.0.1:~d" *port*)))
      (with-fake-server (port s)
          (fake-accept s :reason-code #x9C :properties (list :server-reference reference))
        (let ((c (make-client :servers (list (list "127.0.0.1" (free-port)) (list "127.0.0.1" port))
                              :client-id "referred" :keep-alive 0 :connect-timeout 2)))
          (handler-bind ((connection-refused #'use-server-reference))
            (connect c))
          (is (connectedp c))
          (is (equal (list "127.0.0.1" *port* 1) (multiple-value-list (client-current-server c))))
          (disconnect c)))))
  ;; On reconnection: a DISCONNECT with a Server Reference is followed at
  ;; once, ahead of the rest of the list.
  (with-test-broker ()
    (let ((reference (format nil "127.0.0.1:~d" *port*)))
      (with-fake-server (port s)
          (progn
            (fake-accept s)
            (write-packet (make-instance 'disconnect-packet
                                         :reason-code #x9C
                                         :properties (list :server-reference reference))
                          s)
            (sleep 1))
        (let ((c (make-client :servers (list (list "127.0.0.1" port) (list "127.0.0.1" (free-port)))
                              :client-id "moved-on" :keep-alive 0 :connect-timeout 2
                              :auto-reconnect t :reconnect-delay 30)))
          (connect c)
          (is (wait-until (lambda () (broker-conn-for *broker* "moved-on")) :timeout 5))
          (is (wait-until (lambda () (connectedp c))))
          (is (equal (list "127.0.0.1" *port* 0) (multiple-value-list (client-current-server c))))
          (disconnect c))))))

;;; ------------------------------------------------------------------
;;; A minimal HTTP CONNECT and SOCKS5 proxy

(defstruct test-proxy
  kind username password listener thread
  (lock (bt:make-lock "test proxy"))
  (sockets '())
  (connection-threads '())
  ;; What clients asked for: (address-type host port), address type :http,
  ;; or SOCKS5's 1 (IPv4), 3 (domain name) or 4 (IPv6).
  (requests '())
  ;; Set by STOP-TEST-PROXY to end the accept thread.
  (stopped nil))

(defun test-proxy-port (proxy)
  (usocket:get-local-port (test-proxy-listener proxy)))

(defun test-proxy-url (proxy &optional userinfo)
  (format nil "~(~a~)://~@[~a@~]127.0.0.1:~d" (test-proxy-kind proxy) userinfo
          (test-proxy-port proxy)))

(defun relay (in out)
  "Copy bytes from IN to OUT, flushing whenever IN has nothing more ready."
  (ignore-errors
   (loop for b = (read-byte in nil nil)
         while b
         do (write-byte b out)
            (unless (listen in) (finish-output out)))))

(defun proxy-tunnel (proxy client host port reply)
  "Connect to HOST:PORT, call REPLY with success or failure, and relay."
  (let ((target (ignore-errors
                 (usocket:socket-connect (if (equal host "localhost") "127.0.0.1" host) port
                                         :element-type '(unsigned-byte 8)))))
    (funcall reply (and target t))
    (when target
      (bt:with-lock-held ((test-proxy-lock proxy)) (push target (test-proxy-sockets proxy)))
      (let* ((cs (usocket:socket-stream client))
             (ts (usocket:socket-stream target))
             (up (bt:make-thread (lambda ()
                                   (relay cs ts)
                                   (ignore-errors (usocket:socket-shutdown target :output)))
                                 :name "test proxy relay")))
        (relay ts cs)
        ;; Wake the other relay with a shutdown. Sockets are closed only by
        ;; STOP-TEST-PROXY, after every thread using them has ended: closing
        ;; a socket another thread still reads frees its descriptor for
        ;; reuse, and that thread then reads (and relays) bytes from
        ;; whatever opens next, such as another connection.
        (ignore-errors (usocket:socket-shutdown client :io))
        (ignore-errors (usocket:socket-shutdown target :io))
        (mqtt5::join-quietly up 3)))))

(defun serve-http-proxy (proxy client)
  (let ((s (usocket:socket-stream client)))
    (multiple-value-bind (start headers) (read-http-head s)
      (let* ((target (subseq start 8 (position #\Space start :from-end t)))
             (colon (position #\: target :from-end t))
             (host (string-trim "[]" (subseq target 0 colon)))
             (port (parse-integer target :start (1+ colon)))
             (wanted (and (test-proxy-username proxy)
                          (concatenate 'string "Basic "
                                       (base64-encode
                                        (utf8-encode (format nil "~a:~a"
                                                             (test-proxy-username proxy)
                                                             (test-proxy-password proxy))))))))
        (bt:with-lock-held ((test-proxy-lock proxy))
          (push (list :http host port) (test-proxy-requests proxy)))
        (flet ((answer (status)
                 (mqtt5::write-http-head s status '())))
          (cond ((not (string= "CONNECT " start :end2 8))
                 (answer "HTTP/1.1 405 Method Not Allowed"))
                ((and wanted (not (equal wanted (cdr (assoc "proxy-authorization" headers
                                                            :test #'string=)))))
                 (mqtt5::write-http-head s "HTTP/1.1 407 Proxy Authentication Required"
                                         '(("Proxy-Authenticate" . "Basic realm=\"test\""))))
                (t (proxy-tunnel proxy client host port
                                 (lambda (ok)
                                   (answer (if ok
                                               "HTTP/1.1 200 Connection established"
                                               "HTTP/1.1 502 Bad Gateway")))))))))))

(defun serve-socks5-proxy (proxy client)
  (let ((s (usocket:socket-stream client)))
    (labels ((take (n) (let ((v (make-array n :element-type '(unsigned-byte 8))))
                        (read-sequence v s)
                        v))
             (put (&rest bytes) (write-sequence (apply #'octets bytes) s) (finish-output s)))
      (let* ((head (take 2))
             (methods (coerce (take (aref head 1)) 'list))
             (need-auth (test-proxy-username proxy)))
        (cond ((and need-auth (member 2 methods))
               (put 5 2)
               (let* ((ulen (aref (take 2) 1))
                      (user (utf8-decode (take ulen)))
                      (pass (utf8-decode (take (aref (take 1) 0)))))
                 (unless (and (equal user (test-proxy-username proxy))
                              (equal pass (test-proxy-password proxy)))
                   (put 1 1)
                   (return-from serve-socks5-proxy))
                 (put 1 0)))
              ((and (not need-auth) (member 0 methods)) (put 5 0))
              (t (put 5 #xFF) (return-from serve-socks5-proxy)))
        (let* ((req (take 4))
               (atyp (aref req 3))
               (host (ecase atyp
                       (1 (format nil "~{~d~^.~}" (coerce (take 4) 'list)))
                       (3 (map 'string #'code-char (take (aref (take 1) 0))))
                       (4 (let ((v (take 16)))
                            (format nil "~{~(~x~)~^:~}"
                                    (loop for i from 0 below 16 by 2
                                          collect (+ (* 256 (aref v i)) (aref v (1+ i)))))))))
               (port-octets (take 2))
               (port (+ (* 256 (aref port-octets 0)) (aref port-octets 1))))
          (bt:with-lock-held ((test-proxy-lock proxy))
            (push (list atyp host port) (test-proxy-requests proxy)))
          (proxy-tunnel proxy client host port
                        (lambda (ok)
                          (if ok
                              (put 5 0 0 1 0 0 0 0 0 0)
                              (put 5 5 0 1 0 0 0 0 0 0)))))))))

(defun start-test-proxy (kind &key username password)
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (proxy (make-test-proxy :kind kind :username username :password password
                                 :listener listener)))
    (setf (test-proxy-thread proxy)
          (bt:make-thread
           (lambda ()
             (loop
               (let ((client (accept-unless-stopped listener
                                                    (lambda () (test-proxy-stopped proxy)))))
                 (unless client (return))
                 (bt:with-lock-held ((test-proxy-lock proxy))
                   (push client (test-proxy-sockets proxy))
                   (push (bt:make-thread
                          (lambda ()
                            (unwind-protect
                                 (ignore-errors
                                  (if (eq kind :http)
                                      (serve-http-proxy proxy client)
                                      (serve-socks5-proxy proxy client)))
                              (ignore-errors (usocket:socket-shutdown client :io))))
                          :name "test proxy connection")
                         (test-proxy-connection-threads proxy))))))
           :name "test proxy"))
    proxy))

(defun stop-test-proxy (proxy)
  ;; The accept thread notices STOPPED and ends before the listener is
  ;; closed, and sockets are shut down to wake the threads using them and
  ;; closed only after those threads end: see ACCEPT-UNLESS-STOPPED and
  ;; PROXY-TUNNEL.
  (setf (test-proxy-stopped proxy) t)
  (mqtt5::join-quietly (test-proxy-thread proxy) 3)
  (ignore-errors (usocket:socket-close (test-proxy-listener proxy)))
  (let ((sockets (bt:with-lock-held ((test-proxy-lock proxy)) (test-proxy-sockets proxy))))
    (dolist (s sockets)
      (ignore-errors (usocket:socket-shutdown s :io)))
    (dolist (th (bt:with-lock-held ((test-proxy-lock proxy))
                  (test-proxy-connection-threads proxy)))
      (mqtt5::join-quietly th 3))
    (dolist (s sockets)
      (ignore-errors (usocket:socket-close s)))))

(defmacro with-test-proxy ((var kind &rest args) &body body)
  `(let ((,var (start-test-proxy ,kind ,@args)))
     (unwind-protect (progn ,@body)
       (stop-test-proxy ,var))))

(defun proxied-roundtrip (&rest client-args)
  "Connect with CLIENT-ARGS, publish to ourselves at QoS 1, and return the
payload received."
  (let ((c (apply #'make-client :client-id "proxied" :connect-timeout 10 client-args)))
    (connect c)
    (unwind-protect
         (progn
           (subscribe c "proxy/echo" :qos 1)
           (publish c "proxy/echo" "tunnelled" :qos 1)
           (let ((m (receive-message c :timeout 5)))
             (and m (message-payload-string m))))
      (disconnect c))))

;;; ------------------------------------------------------------------
;;; Proxy tests

(test proxy-arguments
  (flet ((p (url)
           (let ((p (parse-proxy-url url)))
             (list (mqtt5::proxy-type p) (mqtt5::proxy-host p) (mqtt5::proxy-port p)
                   (mqtt5::proxy-username p) (mqtt5::proxy-password p)))))
    (is (equal '(:http "proxy" 8080 nil nil) (p "http://proxy")))
    (is (equal '(:http "proxy" 3128 "u" "p:w") (p "HTTP://u:p%3Aw@proxy:3128/")))
    (is (equal '(:socks5 "::1" 1080 "u" nil) (p "socks5://u@[::1]")))
    (is (equal '(:socks5h "s" 9050 nil nil) (p "socks5h://s:9050")))
    (dolist (bad '("proxy:8080" "https://proxy" "http://" "http://h:x" "http://h:0"))
      (signals proxy-error (p bad) "~s" bad)))
  (signals proxy-error (make-proxy :type :socks4 :host "h"))
  (signals proxy-error (make-client :host "h" :proxy "ftp://p"))
  (signals proxy-error (make-client :host "h" :proxy '(:host "p" :password "x")))
  (is (= 1080 (mqtt5::proxy-port (make-proxy :type :socks5 :host "p"))))
  ;; :ENVIRONMENT reads ALL_PROXY and NO_PROXY only when asked to.
  (flet ((env (alist)
           (lambda (name) (cdr (assoc name alist :test #'string=)))))
    (is (null (environment-proxy "h" (env '()))))
    (is (eq :socks5h (mqtt5::proxy-type
                      (environment-proxy "h" (env '(("ALL_PROXY" . "socks5h://p:1")))))))
    (is (equal "p" (mqtt5::proxy-host
                    (environment-proxy "h" (env '(("all_proxy" . "p:3128")))))))
    (let ((e (env '(("ALL_PROXY" . "http://p") ("no_proxy" . "localhost, .example.com")))))
      (is (null (environment-proxy "localhost" e)))
      (is (null (environment-proxy "broker.example.com" e)))
      (is (null (environment-proxy "example.com" e)))
      (is (environment-proxy "badexample.com" e))
      (is (environment-proxy "broker" e)))
    (is (null (environment-proxy "h" (env '(("ALL_PROXY" . "http://p") ("NO_PROXY" . "*"))))))))

(test http-connect-proxy
  (with-test-broker ()
    (with-test-proxy (proxy :http)
      (is (equal "tunnelled" (proxied-roundtrip :host "127.0.0.1" :port *port*
                                                :proxy (test-proxy-url proxy))))
      (is (equal (list (list :http "127.0.0.1" *port*)) (test-proxy-requests proxy))))
    (with-test-proxy (proxy :http :username "user" :password "secret")
      (is (equal "tunnelled"
                 (proxied-roundtrip :host "127.0.0.1" :port *port*
                                    :proxy (list :host "127.0.0.1" :port (test-proxy-port proxy)
                                                 :username "user" :password "secret"))))
      (handler-case (progn (proxied-roundtrip :host "127.0.0.1" :port *port*
                                              :proxy (test-proxy-url proxy "user:wrong"))
                           (fail "connected with a wrong password"))
        (proxy-error (e) (is (search "407" (princ-to-string e)))))
      (handler-case (progn (proxied-roundtrip :host "127.0.0.1" :port *port*
                                              :proxy (test-proxy-url proxy))
                           (fail "connected without credentials"))
        (proxy-error (e) (is (search "required" (princ-to-string e))))))
    ;; The proxy cannot reach the target.
    (with-test-proxy (proxy :http)
      (signals proxy-error (proxied-roundtrip :host "127.0.0.1" :port (free-port)
                                              :proxy (test-proxy-url proxy))))))

(test socks5-proxy
  (with-test-broker ()
    (with-test-proxy (proxy :socks5)
      (is (equal "tunnelled" (proxied-roundtrip :host "127.0.0.1" :port *port*
                                                :proxy (test-proxy-url proxy))))
      ;; socks5h:// leaves the name to the proxy (RFC 1928 address type 3).
      (is (equal "tunnelled" (proxied-roundtrip :host "localhost" :port *port*
                                                :proxy (format nil "socks5h://127.0.0.1:~d"
                                                               (test-proxy-port proxy)))))
      (is (equal (list (list 3 "localhost" *port*) (list 1 "127.0.0.1" *port*))
                 (test-proxy-requests proxy)))
      (signals proxy-error (proxied-roundtrip :host "127.0.0.1" :port (free-port)
                                              :proxy (test-proxy-url proxy))))
    (with-test-proxy (proxy :socks5 :username "user" :password "secret")
      (is (equal "tunnelled" (proxied-roundtrip :host "127.0.0.1" :port *port*
                                                :proxy (test-proxy-url proxy "user:secret"))))
      (handler-case (progn (proxied-roundtrip :host "127.0.0.1" :port *port*
                                              :proxy (test-proxy-url proxy "user:wrong"))
                           (fail "connected with a wrong password"))
        (proxy-error (e) (is (search "authentication failed" (princ-to-string e)))))
      (handler-case (progn (proxied-roundtrip :host "127.0.0.1" :port *port*
                                              :proxy (test-proxy-url proxy))
                           (fail "connected without credentials"))
        (proxy-error (e) (is (search "user name and password" (princ-to-string e))))))))

(test proxy-handshake-timeout
  ;; A proxy that accepts the connection and never answers.
  (with-fake-server (port s)
      (progn s (sleep 5))
    (let ((start (get-internal-real-time)))
      (handler-case (progn (connect (make-client :host "127.0.0.1" :port 1883
                                                 :proxy (format nil "socks5://127.0.0.1:~d" port)
                                                 :connect-timeout 1))
                           (fail "connected"))
        (proxy-error (e) (is (search "no answer" (princ-to-string e)))))
      (is (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 4)))))

(defun proxied-result (&rest client-args)
  "PROXIED-ROUNDTRIP's payload, or a description of the error it signalled
followed by what was logged meanwhile."
  (collected-log t)
  (handler-case (apply #'proxied-roundtrip client-args)
    (error (e)
      (sleep 0.5)
      (format nil "~a: ~a~{~%    ~a~}" (type-of e) e (collected-log)))))

(test proxy-with-tls-and-websocket
  (with-collected-log ()
    (proxy-with-tls-and-websocket-cases)))

(defun proxy-with-tls-and-websocket-cases ()
  (with-ws-broker ()
    (with-test-proxy (proxy :http)
      (let ((result (proxied-result :url (format nil "ws://127.0.0.1:~d/mqtt" *port*)
                                    :proxy (test-proxy-url proxy))))
        (is (equal "tunnelled" result) "ws through an http proxy: ~a" result))))
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (kind '(:http :socks5h))
        (with-test-proxy (proxy kind)
          (dolist (backend '(:cl+ssl :pure-tls))
            (with-tls-broker (backend)
              (clear-tls-session-cache)
              (let ((result (proxied-result :host "localhost" :port *port*
                                            :tls (client-tls backend :cert nil)
                                            :proxy (test-proxy-url proxy))))
                (is (equal "tunnelled" result)
                    "TLS through ~a proxy, ~a: ~a" kind backend result)))
            ;; wss through the proxy.
            (with-broker (b :listeners (list (list :host "127.0.0.1" :port 0 :websocket t
                                                   :tls (server-tls backend))))
              (clear-tls-session-cache)
              (let ((result (proxied-result :url (format nil "wss://localhost:~d/mqtt"
                                                         (broker-listener-port b))
                                            :tls (client-tls backend :cert nil)
                                            :proxy (test-proxy-url proxy))))
                (is (equal "tunnelled" result)
                    "wss through ~a proxy, ~a: ~a" kind backend result))))))))

(test failover-through-proxy
  ;; Each server can have its own proxy; the first one's proxy cannot reach it.
  (with-test-broker ()
    (with-test-proxy (proxy :socks5)
      (let ((c (make-client :servers (list (list :host "127.0.0.1" :port (free-port))
                                           (list :host "127.0.0.1" :port *port* :proxy nil))
                            :proxy (test-proxy-url proxy)
                            :client-id "via-proxy" :connect-timeout 2)))
        (connect c)
        (is (= 1 (nth-value 2 (client-current-server c))))
        (is (= 1 (length (test-proxy-requests proxy))))
        (disconnect c)))))
