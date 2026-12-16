;;;; proxy.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Client connections through a proxy: HTTP CONNECT (RFC 9110 9.3.6, with
;;;; Basic authentication, RFC 7617) and SOCKS5 (RFC 1928, with
;;;; username/password authentication, RFC 1929). OPEN-TRANSPORT connects to
;;;; the proxy and calls PROXY-CONNECT on the socket's stream; once it
;;;; returns, the stream is a byte tunnel to the broker, and TLS and the
;;;; WebSocket handshake run over it as over a direct connection.
;;;;
;;;; Both protocols are request/response: after the proxy's last reply it sends
;;;; nothing until the client speaks (TLS ClientHello, WebSocket request or MQTT
;;;; CONNECT). So reading the reply through the socket's Lisp stream cannot
;;;; buffer bytes that a TLS library reading the descriptor directly would
;;;; then miss.

(in-package #:mqtt5)

(define-condition proxy-error (mqtt-error) ()
  (:documentation "The proxy refused the connection, or did not speak its
protocol.")
  (:report (lambda (c s)
             (format s "Proxy error~@[: ~a~]" (error-message c)))))

(defun proxy-fail (control &rest args)
  (error 'proxy-error :message (apply #'format nil control args)))

(defstruct (proxy (:constructor %make-proxy (type host port username password)))
  "A proxy to connect through. TYPE is :HTTP (CONNECT), :SOCKS5 (the client
resolves the broker's host name) or :SOCKS5H (the proxy resolves it)."
  type host port username password)

(defmethod print-object ((p proxy) stream)
  (print-unreadable-object (p stream :type t)
    (format stream "~(~a~)://~@[~a@~]~a:~d" (proxy-type p) (proxy-username p)
            (proxy-host p) (proxy-port p))))

(defun default-proxy-port (type)
  (ecase type (:http 8080) ((:socks5 :socks5h) 1080)))

(defun make-proxy (&key (type :http) host port username password)
  "A proxy for the client's :PROXY option. TYPE is :HTTP, :SOCKS5 or :SOCKS5H.
PORT defaults to 8080 for HTTP and 1080 for SOCKS."
  (unless (member type '(:http :socks5 :socks5h))
    (proxy-fail "unknown proxy type ~s" type))
  (unless (and (stringp host) (plusp (length host)))
    (proxy-fail "proxy host must be a non-empty string, not ~s" host))
  (when (and password (not username))
    (proxy-fail "a proxy password needs a user name"))
  (when (and (member type '(:socks5 :socks5h)) username
             (or (> (length (utf8-encode username)) 255)
                 (> (length (utf8-encode (or password ""))) 255)))
    (proxy-fail "SOCKS5 user name and password are limited to 255 bytes"))
  (let ((port (or port (default-proxy-port type))))
    (unless (typep port '(integer 1 65535))
      (proxy-fail "bad proxy port ~s" port))
    (%make-proxy type host port username password)))

(defun parse-proxy-url (url)
  "A PROXY from http://, socks5:// or socks5h:// URL, with an optional
user:password@ (percent-encoded) and :port."
  (let* ((sep (or (search "://" url) (proxy-fail "bad proxy URL ~s: no scheme" url)))
         (scheme (string-downcase (subseq url 0 sep)))
         (type (cond ((string= scheme "http") :http)
                     ((string= scheme "socks5") :socks5)
                     ((string= scheme "socks5h") :socks5h)
                     (t (proxy-fail "bad proxy URL ~s: scheme must be http, socks5 or socks5h"
                                    url))))
         (rest (subseq url (+ sep 3)))
         (authority (subseq rest 0 (position #\/ rest)))
         (at (position #\@ authority :from-end t))
         (userinfo (and at (subseq authority 0 at)))
         (hostport (if at (subseq authority (1+ at)) authority))
         (host nil) (port nil))
    (when (and (plusp (length hostport)) (char= (char hostport 0) #\[))
      (let ((close (or (position #\] hostport) (proxy-fail "bad proxy URL ~s" url))))
        (setf host (subseq hostport 1 close)
              hostport (subseq hostport (1+ close)))))
    (let ((colon (position #\: hostport :from-end t)))
      (unless host (setf host (subseq hostport 0 colon)))
      (when colon
        (let ((digits (subseq hostport (1+ colon))))
          (unless (and (plusp (length digits)) (every #'digit-char-p digits))
            (proxy-fail "bad proxy URL ~s: bad port" url))
          (setf port (parse-integer digits)))))
    (let ((colon (and userinfo (position #\: userinfo))))
      (make-proxy :type type :host host :port port
                  :username (and userinfo
                                 (funcall 'percent-decode (subseq userinfo 0 colon)))
                  :password (and colon
                                 (funcall 'percent-decode (subseq userinfo (1+ colon))))))))

(defun proxy-getenv (name)
  #+sbcl (sb-ext:posix-getenv name)
  #-sbcl (declare (ignore name))
  #-sbcl nil)

(defun no-proxy-match-p (host no-proxy)
  "True if HOST is excluded by NO-PROXY, a comma-separated list of host names
or domain suffixes (\".example.com\" or \"example.com\"); \"*\" excludes all."
  (loop for entry in (split-string no-proxy #\,)
        for e = (string-left-trim "." (string-trim " " entry))
        thereis (or (string= e "*")
                    (and (plusp (length e))
                         (or (string-equal host e)
                             (let ((tail (- (length host) (length e))))
                               (and (plusp tail)
                                    (char= (char host (1- tail)) #\.)
                                    (string-equal host e :start1 tail))))))))

(defun environment-proxy (host &optional (getenv #'proxy-getenv))
  "The proxy from the environment for a connection to HOST: ALL_PROXY (or
all_proxy), unless NO_PROXY (or no_proxy) excludes HOST. NIL if none."
  (flet ((env (name)
           (let ((v (or (funcall getenv (string-downcase name)) (funcall getenv name))))
             (and v (plusp (length v)) v))))
    (let ((url (env "ALL_PROXY"))
          (no-proxy (env "NO_PROXY")))
      (and url
           (not (and no-proxy (no-proxy-match-p host no-proxy)))
           (parse-proxy-url (if (search "://" url) url (concatenate 'string "http://" url)))))))

(defun split-string (string char)
  (loop for start = 0 then (1+ end)
        for end = (position char string :start start)
        collect (subseq string start end)
        while end))

(defun ensure-proxy (spec host)
  "The PROXY to reach HOST through, from a client's :PROXY option: NIL, a
PROXY, a URL string, a plist of MAKE-PROXY arguments, or :ENVIRONMENT."
  (etypecase spec
    (null nil)
    (proxy spec)
    (string (parse-proxy-url spec))
    ((eql :environment) (environment-proxy host))
    (cons (apply #'make-proxy spec))))

(defun check-proxy-spec (spec)
  "Signal an error now, rather than at connect time, if SPEC is malformed."
  (unless (eq spec :environment)
    (ensure-proxy spec nil))
  spec)

;;; ------------------------------------------------------------------
;;; Reading replies. A read may return short (CLAUDE.md); only a read that
;;; makes no progress is the end of the stream.

(defun proxy-read-octets (stream n)
  (let ((buf (make-array n :element-type 'octet)) (pos 0))
    (loop while (< pos n)
          do (let ((got (read-sequence buf stream :start pos)))
               (when (<= got pos)
                 (proxy-fail "the proxy closed the connection"))
               (setf pos got)))
    buf))

(defun proxy-read-byte (stream)
  (aref (proxy-read-octets stream 1) 0))

(defun proxy-write (stream octets)
  (write-sequence octets stream)
  (finish-output stream))

;;; ------------------------------------------------------------------
;;; HTTP CONNECT

(defun http-connect (stream proxy host port)
  (let* ((authority (format nil "~:[~a~;[~a]~]:~d" (find #\: host) host port))
         (headers (list (cons "Host" authority))))
    (when (proxy-username proxy)
      (let ((credentials (format nil "~a:~a" (proxy-username proxy)
                                 (or (proxy-password proxy) ""))))
        (when (find-if (lambda (c) (member c '(#\Return #\Linefeed))) credentials)
          (proxy-fail "CR or LF in proxy credentials"))
        (push (cons "Proxy-Authorization"
                    (concatenate 'string "Basic " (base64-encode (utf8-encode credentials))))
              (cdr headers))))
    (when (find-if (lambda (c) (member c '(#\Return #\Linefeed #\Space))) host)
      (proxy-fail "bad host name ~s" host))
    (write-http-head stream (format nil "CONNECT ~a HTTP/1.1" authority) headers)
    (let ((status-line (handler-case (read-http-head stream)
                         (websocket-handshake-failed (e)
                           (proxy-fail "bad reply to CONNECT (~a)" (error-message e))))))
      ;; "HTTP/1.1 200 Connection established"
      (let* ((sp (position #\Space status-line))
             (code (and sp (< (+ sp 4) (1+ (length status-line)))
                        (ignore-errors (parse-integer status-line :start (1+ sp)
                                                                  :end (+ sp 4))))))
        (unless (and (>= (length status-line) 5) (string= "HTTP/" status-line :end2 5) code)
          (proxy-fail "bad reply to CONNECT: ~s" status-line))
        (unless (<= 200 code 299)
          (proxy-fail "CONNECT ~a refused: ~a~@[ (~a)~]"
                      authority (subseq status-line (1+ sp))
                      (and (= code 407)
                           (if (proxy-username proxy)
                               "proxy authentication failed"
                               "proxy authentication required"))))))))

;;; ------------------------------------------------------------------
;;; SOCKS5

(defparameter +socks5-replies+
  '((1 . "general SOCKS server failure")
    (2 . "connection not allowed by ruleset")
    (3 . "network unreachable")
    (4 . "host unreachable")
    (5 . "connection refused")
    (6 . "TTL expired")
    (7 . "command not supported")
    (8 . "address type not supported")))

(defun ipv4-literal (host)
  "HOST's four octets if it is a dotted quad, else NIL."
  (let ((parts (split-string host #\.)))
    (and (= 4 (length parts))
         (every (lambda (p) (and (<= 1 (length p) 3) (every #'digit-char-p p)
                                 (<= (parse-integer p) 255)))
                parts)
         (map 'octets #'parse-integer parts))))

(defun socks5-address (host remote-dns)
  "The ATYP and address octets of a SOCKS5 request for HOST (RFC 1928 5)."
  (let ((v4 (ipv4-literal host)))
    (cond (v4 (values 1 v4))
          ((and remote-dns (not (find #\: host)))
           (let ((name (utf8-encode host)))
             (unless (<= 1 (length name) 255)
               (proxy-fail "host name too long for SOCKS5: ~s" host))
             (values 3 (concatenate 'octets (vector (length name)) name))))
          (t
           (let ((addr (handler-case (usocket:get-host-by-name host)
                         (error (e) (proxy-fail "cannot resolve ~s: ~a" host e)))))
             (case (length addr)
               (4 (values 1 (coerce addr 'octets)))
               (16 (values 4 (coerce addr 'octets)))
               (t (proxy-fail "cannot resolve ~s" host))))))))

(defun socks5-connect (stream proxy host port)
  (let ((auth (proxy-username proxy)))
    ;; Greeting: version 5 and our methods, 0 (none) and 2 (username/password).
    (proxy-write stream (if auth (octets-of 5 2 0 2) (octets-of 5 1 0)))
    (let ((reply (proxy-read-octets stream 2)))
      (unless (= 5 (aref reply 0))
        (proxy-fail "not a SOCKS5 proxy"))
      (case (aref reply 1)
        (0)
        (2
         (unless auth
           (proxy-fail "SOCKS5 proxy chose a method we did not offer"))
         ;; RFC 1929.
         (let ((user (utf8-encode (proxy-username proxy)))
               (pass (utf8-encode (or (proxy-password proxy) ""))))
           (proxy-write stream (concatenate 'octets (vector 1 (length user)) user
                                            (vector (length pass)) pass))
           (let ((status (proxy-read-octets stream 2)))
             (unless (zerop (aref status 1))
               (proxy-fail "SOCKS5 proxy authentication failed")))))
        (#xFF (proxy-fail "SOCKS5 proxy accepts none of our authentication methods~:[~; ~
                           (it may need a user name and password)~]"
                          (not auth)))
        (t (proxy-fail "SOCKS5 proxy chose a method we did not offer"))))
    ;; CONNECT request.
    (multiple-value-bind (atyp address) (socks5-address host (eq (proxy-type proxy) :socks5h))
      (proxy-write stream (concatenate 'octets (vector 5 1 0 atyp) address
                                       (vector (ldb (byte 8 8) port) (ldb (byte 8 0) port)))))
    (let ((head (proxy-read-octets stream 4)))
      (unless (= 5 (aref head 0))
        (proxy-fail "bad SOCKS5 reply"))
      (unless (zerop (aref head 1))
        (proxy-fail "SOCKS5 CONNECT to ~a:~d refused: ~a" host port
                    (or (cdr (assoc (aref head 1) +socks5-replies+))
                        (format nil "reply 0x~2,'0x" (aref head 1)))))
      ;; The bound address and port, which we do not need.
      (proxy-read-octets stream (+ 2 (case (aref head 3)
                                       (1 4)
                                       (4 16)
                                       (3 (proxy-read-byte stream))
                                       (t (proxy-fail "bad SOCKS5 address type ~d"
                                                      (aref head 3)))))))))

(defun octets-of (&rest bytes)
  (coerce bytes 'octets))

(defun proxy-connect (proxy stream host port)
  "Ask PROXY, over STREAM (connected to it), for a tunnel to HOST:PORT."
  (handler-case
      (ecase (proxy-type proxy)
        (:http (http-connect stream proxy host port))
        ((:socks5 :socks5h) (socks5-connect stream proxy host port)))
    ((or stream-error usocket:socket-error end-of-file) (e)
      (proxy-fail "~a during the proxy handshake" e))))

(defun open-proxy-tunnel (proxy host port connect-timeout)
  "Connect to PROXY and have it open a tunnel to HOST:PORT. Returns the
usocket socket, ready for TLS or MQTT. CONNECT-TIMEOUT bounds connecting to
the proxy and, separately, its handshake."
  (let ((sock (usocket:socket-connect (proxy-host proxy) (proxy-port proxy)
                                      :element-type 'octet
                                      :connection-timeout connect-timeout
                                      :nodelay t))
        (timed-out nil)
        (ok nil))
    (unwind-protect
         (progn
           (handler-bind ((proxy-error
                            (lambda (e)
                              (declare (ignore e))
                              (when timed-out
                                (proxy-fail "no answer from proxy ~a:~d within ~ds"
                                            (proxy-host proxy) (proxy-port proxy)
                                            connect-timeout)))))
             (with-timeout-watchdog (connect-timeout
                                     (lambda ()
                                       (setf timed-out t)
                                       (ignore-errors (usocket:socket-shutdown sock :io))))
               (proxy-connect proxy (usocket:socket-stream sock) host port)))
           (setf ok t)
           sock)
      (unless ok (ignore-errors (usocket:socket-close sock))))))
