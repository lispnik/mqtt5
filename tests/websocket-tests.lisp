;;;; websocket-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT over WebSocket (MQTT v5 section 6, RFC 6455): the handshake and
;;;; framing, our client and broker over ws and wss, and mosquitto interop.

(in-package #:mqtt5/tests)

(def-suite websocket :in mqtt5 :description "MQTT over WebSocket")
(in-suite websocket)

(defun ascii (string) (map '(simple-array (unsigned-byte 8) (*)) #'char-code string))

(defun sha1-hex (string)
  (string-downcase (remove #\Space (hex (sha1 (ascii string))))))

(test sha1-and-base64
  (is (equal "da39a3ee5e6b4b0d3255bfef95601890afd80709" (sha1-hex "")))
  (is (equal "a9993e364706816aba3e25717850c26c9cd0d89d" (sha1-hex "abc")))
  (is (equal "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
             (sha1-hex "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"))
      "two blocks")
  (is (equal '("" "Zg==" "Zm8=" "Zm9v" "Zm9vYg==" "Zm9vYmE=" "Zm9vYmFy")
             (mapcar (lambda (s) (base64-encode (ascii s)))
                     '("" "f" "fo" "foo" "foob" "fooba" "foobar"))))
  ;; RFC 6455 section 1.3.
  (is (equal "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" (websocket-accept-key "dGhlIHNhbXBsZSBub25jZQ=="))))

;;; Raw WebSocket access, for frames and handshakes our client never sends.

(defun ws-raw-handshake (stream &key (path "/mqtt") (protocol "mqtt") (version "13")
                                  (key "dGhlIHNhbXBsZSBub25jZQ==") headers)
  "Send an opening handshake; return the response's status line and headers."
  (let ((text (with-output-to-string (s)
                (format s "GET ~a HTTP/1.1~c~cHost: localhost~c~c" path
                        #\Return #\Linefeed #\Return #\Linefeed)
                (format s "Upgrade: websocket~c~cConnection: Upgrade~c~c"
                        #\Return #\Linefeed #\Return #\Linefeed)
                (when key (format s "Sec-WebSocket-Key: ~a~c~c" key #\Return #\Linefeed))
                (format s "Sec-WebSocket-Version: ~a~c~c" version #\Return #\Linefeed)
                (when protocol
                  (format s "Sec-WebSocket-Protocol: ~a~c~c" protocol #\Return #\Linefeed))
                (loop for (name . value) in headers
                      do (format s "~a: ~a~c~c" name value #\Return #\Linefeed))
                (format s "~c~c" #\Return #\Linefeed))))
    (raw-send stream (ascii text))
    (read-http-head stream)))

(defun ws-raw-frame (stream opcode payload &key (mask t) (fin t))
  "Send one frame, masked as a client's must be unless MASK is NIL."
  (let* ((payload (if (stringp payload) (ascii payload) payload))
         (n (length payload))
         (key (octets 1 2 3 4))
         (head (append (list (logior (if fin #x80 0) opcode))
                       (cond ((< n 126) (list (logior (if mask #x80 0) n)))
                             (t (list (logior (if mask #x80 0) 126) (ash n -8) (logand n 255))))
                       (when mask (coerce key 'list)))))
    (raw-send stream (coerce head '(simple-array (unsigned-byte 8) (*))))
    (raw-send stream (if mask
                         (map '(simple-array (unsigned-byte 8) (*))
                              (lambda (b i) (logxor b (aref key (mod i 4))))
                              payload (loop for i below n collect i))
                         payload))))

(defun ws-raw-read-frame (stream)
  "Read one frame: opcode and unmasked payload, or :CLOSED."
  (handler-case
      (let* ((b0 (read-byte stream)) (b1 (read-byte stream))
             (n (logand b1 #x7F)))
        (setf n (case n
                  (126 (logior (ash (read-byte stream) 8) (read-byte stream)))
                  (127 (loop repeat 8 for v = (read-byte stream)
                             then (logior (ash v 8) (read-byte stream)) finally (return v)))
                  (t n)))
        (let ((key (and (logbitp 7 b1) (raw-read-octets stream 4)))
              (payload (raw-read-octets stream n)))
          (when key
            (dotimes (i n) (setf (aref payload i) (logxor (aref payload i) (aref key (mod i 4))))))
          (values (logand b0 #x0F) payload)))
    (error () :closed)))

(defun ws-raw-read-close (stream)
  "Read one frame and return the status code of the Close frame it must be."
  (multiple-value-bind (opcode payload) (ws-raw-read-frame stream)
    (and (eql opcode 8) (= 2 (length payload))
         (logior (ash (aref payload 0) 8) (aref payload 1)))))

(defun ws-read-packet (stream)
  "Read one data frame and decode the MQTT packet it holds."
  (multiple-value-bind (opcode payload) (ws-raw-read-frame stream)
    (if (eql opcode 2) (decode-packet-octets payload) opcode)))

(defmacro with-ws-broker ((&rest args &key listener-options &allow-other-keys) &body body)
  "WITH-TEST-BROKER with a WebSocket listener at /mqtt. LISTENER-OPTIONS (a
form) are added to the listener's plist; the other ARGS go to the broker."
  (let ((b (gensym "BROKER"))
        (broker-args (loop for (k v) on args by #'cddr
                           unless (eq k :listener-options) append (list k v))))
    `(with-broker (,b :listeners (list (list* :host "127.0.0.1" :port 0 :websocket "/mqtt"
                                              ,listener-options))
                      ,@broker-args)
       (let ((*port* (broker-listener-port ,b))
             (*broker* ,b))
         ,@body))))

(test websocket-handshake-refusals
  (with-ws-broker ()
    (flet ((status (&rest args)
             (with-raw-connection (s)
               (subseq (apply #'ws-raw-handshake s args) 0 12))))
      (is (equal "HTTP/1.1 101" (status)))
      (is (equal "HTTP/1.1 101" (status :protocol nil)) "no subprotocol offered")
      (is (equal "HTTP/1.1 404" (status :path "/other")))
      (is (equal "HTTP/1.1 400" (status :key nil)))
      (is (equal "HTTP/1.1 400" (status :protocol "mqttv3.1")))
      (is (equal "HTTP/1.1 426" (status :version "8"))))
    (with-raw-connection (s)
      (multiple-value-bind (status headers) (ws-raw-handshake s)
        (declare (ignore status))
        (is (equal "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
                   (cdr (assoc "sec-websocket-accept" headers :test #'string=))))
        (is (equal "mqtt" (cdr (assoc "sec-websocket-protocol" headers :test #'string=))))))))

(test websocket-handshake-timeout
  (with-ws-broker (:connect-timeout 1)
    (with-raw-connection (s)
      (raw-send s (ascii "GET /mqtt HTTP/1.1"))   ; and nothing more
      (is (member (raw-read s) '(nil :closed)))
      (is (wait-until (lambda () (zerop (broker-pending-count *broker*))))))))

(test websocket-framing
  (with-ws-broker ()
    (with-raw-connection (s)
      (ws-raw-handshake s)
      ;; A packet split across frames, then two packets in one frame
      ;; (MQTT-6.0.0-2), with a ping in between.
      (let ((connect (encode-packet (make-instance 'connect-packet :client-id "raw"))))
        (ws-raw-frame s 2 (subseq connect 0 5) :fin nil)
        (ws-raw-frame s 9 "are you there")
        (ws-raw-frame s 0 (subseq connect 5)))
      (multiple-value-bind (opcode payload) (ws-raw-read-frame s)
        (is (eql 10 opcode) "pong")
        (is (equal "are you there" (map 'string #'code-char payload))))
      (is (typep (ws-read-packet s) 'connack-packet))
      (ws-raw-frame s 2 (concatenate '(simple-array (unsigned-byte 8) (*))
                                     (encode-packet (make-instance 'pingreq-packet))
                                     (encode-packet (make-instance 'pingreq-packet))))
      (is (typep (ws-read-packet s) 'pingresp-packet))
      (is (typep (ws-read-packet s) 'pingresp-packet))
      ;; A close frame is echoed and ends the connection.
      (ws-raw-frame s 8 (octets 3 232))
      (multiple-value-bind (opcode payload) (ws-raw-read-frame s)
        (is (eql 8 opcode))
        (is (equalp (octets 3 232) payload)))
      (is (eq :closed (ws-raw-read-frame s))))))

(test websocket-bad-frames-close
  (with-ws-broker ()
    ;; MQTT in a text frame (MQTT-6.0.0-1).
    (with-raw-connection (s)
      (ws-raw-handshake s)
      (ws-raw-frame s 1 (encode-packet (make-instance 'connect-packet :client-id "t")))
      ;; Unsupported data (RFC 6455 7.4.1).
      (is (eql 1003 (ws-raw-read-close s)))
      (is (eq :closed (ws-raw-read-frame s))))
    ;; An unmasked client frame (RFC 6455 5.1): protocol error.
    (with-raw-connection (s)
      (ws-raw-handshake s)
      (ws-raw-frame s 2 (encode-packet (make-instance 'connect-packet :client-id "u")) :mask nil)
      (is (eql 1002 (ws-raw-read-close s)))
      (is (eq :closed (ws-raw-read-frame s))))
    (is (wait-until (lambda () (zerop (broker-pending-count *broker*)))))))

(defun ws-raw-connect (stream client-id)
  (ws-raw-handshake stream)
  (ws-raw-frame stream 2 (encode-packet (make-instance 'connect-packet :client-id client-id)))
  (ws-read-packet stream))

(test websocket-broker-close-handshake
  ;; A connection the broker ends gets a Close frame after the DISCONNECT, so
  ;; browsers see a clean close (code 1000) instead of 1006 (RFC 6455 7.1.1).
  (with-ws-broker ()
    (with-raw-connection (s)
      (is (typep (ws-raw-connect s "c1") 'connack-packet))
      ;; A second CONNECT is a protocol error (MQTT-3.1.0-2).
      (ws-raw-frame s 2 (encode-packet (make-instance 'connect-packet :client-id "c1")))
      (let ((p (ws-read-packet s)))
        (is (typep p 'disconnect-packet))
        (is (eql #x82 (and (typep p 'disconnect-packet) (packet-reason-code p)))))
      (is (eql 1000 (ws-raw-read-close s)))
      ;; Data after the broker's Close is dropped, and our Close ends it.
      (ws-raw-frame s 2 (encode-packet (make-instance 'pingreq-packet)))
      (ws-raw-frame s 8 (octets 3 232))
      (is (eq :closed (ws-raw-read-frame s))))
    ;; A client that never answers the Close is dropped after the grace period.
    (with-raw-connection (s)
      (is (typep (ws-raw-connect s "c2") 'connack-packet))
      (ws-raw-frame s 2 (encode-packet (make-instance 'connect-packet :client-id "c2")))
      (is (typep (ws-read-packet s) 'disconnect-packet))
      (is (eql 1000 (ws-raw-read-close s)))
      (is (eq :closed (ws-raw-read-frame s))))
    (is (wait-until (lambda () (zerop (hash-table-count (broker-connections *broker*))))))))

(test websocket-client-close-handshake
  ;; DISCONNECT sends a Close frame after the DISCONNECT packet and waits for
  ;; the server's answer (RFC 6455 7.1.1).
  (let ((seen '()))
    (with-fake-server (port raw)
        (progn
          (websocket-server-handshake raw :path "/mqtt")
          (let ((ws (make-instance 'websocket-stream :inner raw :role :server)))
            (fake-accept ws)
            (push (type-of (read-packet ws)) seen)
            (push (ws-raw-read-close raw) seen)
            (ws-raw-frame raw 8 (octets 3 232) :mask nil)))
      (let ((c (make-client :host "127.0.0.1" :port port :websocket "/mqtt"
                            :client-id "wsclose")))
        (connect c)
        (let ((start (get-internal-real-time)))
          (disconnect c)
          (is (< (- (get-internal-real-time) start)
                 (* 1 internal-time-units-per-second))
              "the server's answer ends the wait"))))
    (is (equal '(1000 disconnect-packet) seen))))

(test websocket-short-reads
  ;; Frames arriving a few bytes at a time, as over TLS.
  (let* ((packets (list (make-instance 'publish-packet :topic "a/b" :qos 1 :id 7
                                                       :payload (make-array 5000 :initial-element 9
                                                                                 :element-type '(unsigned-byte 8)))
                        (make-instance 'pingreq-packet)))
         (wire (let ((out (make-array 0 :element-type '(unsigned-byte 8) :adjustable t
                                        :fill-pointer 0)))
                 (dolist (p packets)
                   (let ((octets (encode-packet p)))
                     ;; Split each packet over two masked frames.
                     (loop with half = (floor (length octets) 2)
                           for (start end fin) in (list (list 0 half nil)
                                                        (list half (length octets) t))
                           for opcode in '(2 0)
                           do (let ((n (- end start)) (key '(9 8 7 6)))
                                (vector-push-extend (logior (if fin #x80 0) opcode) out)
                                (if (< n 126)
                                    (vector-push-extend (logior #x80 n) out)
                                    (progn (vector-push-extend (logior #x80 126) out)
                                           (vector-push-extend (ash n -8) out)
                                           (vector-push-extend (logand n 255) out)))
                                (dolist (k key) (vector-push-extend k out))
                                (loop for i from start below end
                                      for j from 0
                                      do (vector-push-extend
                                          (logxor (aref octets i) (nth (mod j 4) key))
                                          out))))))
                 (coerce out '(simple-array (unsigned-byte 8) (*)))))
         (ws (make-instance 'websocket-stream :inner (make-short-read-stream wire 7)
                                              :role :server)))
    (let ((p (read-packet ws)))
      (is (typep p 'publish-packet))
      (is (= 5000 (length (packet-payload p))))
      (is (= 7 (packet-id p))))
    (is (typep (read-packet ws) 'pingreq-packet))
    (is (null (read-packet ws)))))

(defun ws-roundtrip (port &key tls (path t) (host "127.0.0.1"))
  (let ((c (make-client :host host :port port :websocket path :tls tls
                        :connect-timeout 10 :client-id "ws-client")))
    (connect c)
    (unwind-protect
         (progn
           (subscribe c "ws/#" :qos 2)
           (dolist (q '(0 1 2)) (publish c "ws/q" (format nil "q~d" q) :qos q))
           (publish c "ws/big" (make-array 300000 :element-type '(unsigned-byte 8)
                                                  :initial-element 7)
                    :qos 1)
           (let ((ms (receive-all c)))
             (list (payloads (butlast ms))
                   (length (message-payload (car (last ms)))))))
      (disconnect c))))

(test websocket-client-and-broker
  (with-ws-broker ()
    (is (equal '(("q0" "q1" "q2") 300000) (ws-roundtrip *port*)))
    (signals websocket-handshake-failed (ws-roundtrip *port* :path "/elsewhere"))))

(test websocket-over-tls
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (server '(:cl+ssl :pure-tls))
        (with-broker (b :listeners (list (list :host "127.0.0.1" :port 0 :websocket t
                                               :tls (server-tls server))))
          (dolist (client '(:cl+ssl :pure-tls))
            (clear-tls-session-cache)
            (is (equal '(("q0" "q1" "q2") 300000)
                       (ws-roundtrip (broker-listener-port b) :host "localhost"
                                                              :tls (client-tls client :cert nil)))
                "wss: ~a client, ~a broker" client server))))))

(defun mosquitto-websocket-p ()
  "True if mosquitto and its clients speak WebSocket (mosquitto 2.1 or later)."
  (and (mosquitto-available-p)
       (search "--ws" (uiop:run-program '("mosquitto_sub" "--help")
                                        :output :string :error-output :output
                                        :ignore-error-status t))))

(test client-against-mosquitto-websocket
  (if (not (mosquitto-websocket-p))
      (skip "mosquitto 2.1 or later is not installed")
      (with-mosquitto (port :websocket t)
        (is (equal '(("q0" "q1" "q2") 300000) (ws-roundtrip port))))))

(test mosquitto-tools-against-broker-websocket
  (if (not (mosquitto-websocket-p))
      (skip "mosquitto 2.1 or later is not installed")
      (with-ws-broker ()
        (let* ((port (princ-to-string *port*))
               (proc (run-mosquitto-sub (list "--ws" "-h" "127.0.0.1" "-p" port "-t" "ws/#"
                                              "-q" "2" "-C" "1" "-W" "10"))))
          (is (wait-until (lambda () (plusp (broker-session-count *broker*)))))
          (sleep 0.2)
          (uiop:run-program (list "mosquitto_pub" "-V" "5" "--ws" "-h" "127.0.0.1" "-p" port
                                  "-t" "ws/x" "-q" "1" "-m" "over websocket"))
          (is (equal '("over websocket") (process-output-lines proc)))))))

;;; Security and the opening handshake as seen by hooks

(test websocket-origin-check
  (dolist (allowed (list '("https://app.example.com")
                         (lambda (origin) (string-equal origin "https://app.example.com"))))
    (with-ws-broker (:listener-options (list :allowed-origins allowed))
      (flet ((status (&rest headers)
               (with-raw-connection (s)
                 (subseq (ws-raw-handshake s :headers headers) 0 12))))
        (is (equal "HTTP/1.1 101" (status '("Origin" . "https://app.example.com"))))
        (is (equal "HTTP/1.1 101" (status '("Origin" . "HTTPS://APP.EXAMPLE.COM")))
            "origins compare without regard to case")
        (is (equal "HTTP/1.1 403" (status '("Origin" . "https://evil.example"))))
        (is (equal "HTTP/1.1 101" (status)) "not a browser: no Origin header")))))

(test hooks-see-websocket-handshake
  (let ((seen '()))
    (with-broker (b :listeners '((:host "127.0.0.1" :port 0 :websocket t)
                                 (:host "127.0.0.1" :port 0))
                    :authenticate (lambda (id user pass)
                                    (declare (ignore user pass))
                                    (push (list id (connection-websocket-target *connection*)
                                                (connection-websocket-header *connection*
                                                                             "Authorization"))
                                          seen)
                                    t))
      (let ((ws (make-client :url (format nil "ws://127.0.0.1:~d/mqtt?token=abc"
                                          (broker-listener-port b 0))
                             :websocket-headers '(("Authorization" . "Bearer xyz"))
                             :client-id "browser"))
            (tcp (make-client :host "127.0.0.1" :port (broker-listener-port b 1)
                              :client-id "plain")))
        (connect ws) (connect tcp)
        (disconnect ws) (disconnect tcp)))
    (is (equal '(("browser" "/mqtt?token=abc" "Bearer xyz") ("plain" nil nil))
               (reverse seen)))))

(test websocket-trust-proxy
  (flet ((peer (trust)
           (with-ws-broker (:listener-options (list :trust-proxy trust))
             (with-raw-connection (s)
               (ws-raw-handshake s :headers '(("X-Forwarded-For" . "6.6.6.6, 203.0.113.7")))
               (ws-raw-frame s 2 (encode-packet (make-instance 'connect-packet :client-id "p")))
               (ws-read-packet s)
               (let ((conn (first (broker-clients *broker*))))
                 (list (connection-peer-address conn) (connection-peer-port conn)))))))
    (is (equal '("203.0.113.7" nil) (peer t))
        "the entry the proxy added, not one the client sent")
    (destructuring-bind (address port) (peer nil)
      (is (equal "127.0.0.1" address) "untrusted: the socket's peer")
      (is (integerp port)))))

(test client-urls
  (is (equal '(:host "h") (parse-mqtt-url "mqtt://h")))
  (is (equal '(:tls t :port 8883 :host "h") (parse-mqtt-url "mqtts://h:8883")))
  (is (equal '(:websocket "/mqtt" :host "h") (parse-mqtt-url "ws://h")))
  (is (equal '(:websocket "/a/b?x=1" :tls t :host "h") (parse-mqtt-url "wss://h/a/b?x=1")))
  (is (equal '(:websocket "/mqtt" :port 9001 :host "::1") (parse-mqtt-url "ws://[::1]:9001")))
  (is (equal '(:password "p@ss:w" :username "me" :host "h")
             (parse-mqtt-url "mqtt://me:p%40ss%3Aw@h")))
  (dolist (bad '("h:1883" "http://h" "mqtt://" "mqtt://h:0" "mqtt://h:x" "mqtt://h/path"
                 "ws://[::1"))
    (signals mqtt-error (parse-mqtt-url bad) "~s" bad))
  ;; Explicit arguments win over the URL.
  (let ((c (make-client :url "mqtts://h:1/" :port 2 :tls nil)))
    (is (equal "h" (mqtt5::client-host c)))
    (is (= 2 (client-effective-port c)))
    (is (null (mqtt5::client-tls c))))
  (is (= 443 (client-effective-port (make-client :url "wss://h")))))

(test websocket-header-checks
  (dolist (headers (list (list (cons "X-Bad" (format nil "a~c~cInjected: yes" #\Return #\Linefeed)))
                        (list (cons "X-Bad" (format nil "a~%b")))
                        '(("Bad Name" . "v"))
                        '(("Host" . "elsewhere"))
                        '(("sec-websocket-protocol" . "other"))))
    (signals mqtt-error (make-client :websocket t :websocket-headers headers) "~s" headers)))

(test websocket-pongs-and-data-interleave
  ;; The reader thread sends pongs while the writer thread sends data; a flush
  ;; outside the write lock once sent buffered bytes twice.
  (with-ws-broker ()
    (with-raw-connection (s)
      (ws-raw-handshake s)
      (ws-raw-frame s 2 (encode-packet (make-instance 'connect-packet :client-id "busy")))
      (is (typep (ws-read-packet s) 'connack-packet))
      (ws-raw-frame s 2 (encode-packet (make-instance 'subscribe-packet :id 1
                                                      :subscriptions (list (make-subscription "t")))))
      (is (typep (ws-read-packet s) 'suback-packet))
      (let* ((n 2000) (pings 300)
             (broker *broker*)          ; specials are not seen by new threads
             (publisher (bt:make-thread
                         (lambda ()
                           (dotimes (i n) (broker-publish broker "t" (princ-to-string i))))
                         :name "publisher"))
             (payloads '()) (pongs 0) (bad nil))
        (dotimes (i pings) (ws-raw-frame s 9 (princ-to-string i)))
        (bt:join-thread publisher)
        (loop until (or bad (and (= pongs pings) (= (length payloads) n)))
              do (multiple-value-bind (opcode payload) (ws-raw-read-frame s)
                   (case opcode
                     (10 (incf pongs))
                     (2 (let ((p (handler-case (decode-packet-octets payload)
                                   (error () nil))))
                          (if (typep p 'publish-packet)
                              (push (map 'string #'code-char (packet-payload p)) payloads)
                              (setf bad (list :frame payload)))))
                     (t (setf bad (list :opcode opcode))))))
        (is (null bad) "malformed output: ~s" bad)
        (is (= pings pongs))
        (is (equal (loop for i below n collect (princ-to-string i)) (reverse payloads))
            "each message once, in order")))))
