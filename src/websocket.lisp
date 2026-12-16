;;;; websocket.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT over WebSocket (MQTT v5 section 6, RFC 6455): the opening handshake
;;;; for both ends and a binary stream that carries MQTT packets in WebSocket
;;;; binary frames. It sits on the transport's stream, plain or TLS, so the
;;;; transport's IO mode is unchanged.

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; SHA-1 and base64, for Sec-WebSocket-Accept. Small enough to keep the core
;;; free of dependencies.

(defun sha1 (octets)
  "The 20-octet SHA-1 digest of OCTETS."
  (labels ((rotl (x n) (logand #xFFFFFFFF (logior (ash x n) (ash x (- n 32)))))
           (add (&rest xs) (logand #xFFFFFFFF (apply #'+ xs))))
    (let* ((len (length octets))
           (padded-len (* 64 (ceiling (+ len 9) 64)))
           (m (make-octets padded-len))
           (w (make-array 80 :element-type '(unsigned-byte 32)))
           (h0 #x67452301) (h1 #xEFCDAB89) (h2 #x98BADCFE) (h3 #x10325476) (h4 #xC3D2E1F0))
      (replace m octets)
      (setf (aref m len) #x80)
      (let ((bits (* 8 len)))
        (dotimes (i 8)
          (setf (aref m (- padded-len 1 i)) (ldb (byte 8 (* 8 i)) bits))))
      (loop for block from 0 below padded-len by 64
            do (dotimes (i 16)
                 (let ((j (+ block (* 4 i))))
                   (setf (aref w i) (logior (ash (aref m j) 24) (ash (aref m (+ j 1)) 16)
                                            (ash (aref m (+ j 2)) 8) (aref m (+ j 3))))))
               (loop for i from 16 below 80
                     do (setf (aref w i) (rotl (logxor (aref w (- i 3)) (aref w (- i 8))
                                                       (aref w (- i 14)) (aref w (- i 16)))
                                               1)))
               (let ((a h0) (b h1) (c h2) (d h3) (e h4))
                 (dotimes (i 80)
                   (multiple-value-bind (f k)
                       (cond ((< i 20) (values (logior (logand b c)
                                                       (logand (logxor b #xFFFFFFFF) d))
                                               #x5A827999))
                             ((< i 40) (values (logxor b c d) #x6ED9EBA1))
                             ((< i 60) (values (logior (logand b c) (logand b d) (logand c d))
                                               #x8F1BBCDC))
                             (t (values (logxor b c d) #xCA62C1D6)))
                     (let ((temp (add (rotl a 5) f e k (aref w i))))
                       (setf e d d c c (rotl b 30) b a a temp))))
                 (setf h0 (add h0 a) h1 (add h1 b) h2 (add h2 c) h3 (add h3 d) h4 (add h4 e))))
      (let ((out (make-octets 20)))
        (loop for h in (list h0 h1 h2 h3 h4)
              for i from 0 by 4
              do (dotimes (j 4)
                   (setf (aref out (+ i j)) (ldb (byte 8 (* 8 (- 3 j))) h))))
        out))))

(defun base64-encode (octets)
  (let ((alphabet "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"))
    (with-output-to-string (s)
      (loop for i from 0 below (length octets) by 3
            do (let* ((n (min 3 (- (length octets) i)))
                      (v (logior (ash (aref octets i) 16)
                                 (if (> n 1) (ash (aref octets (+ i 1)) 8) 0)
                                 (if (> n 2) (aref octets (+ i 2)) 0))))
                 (dotimes (j 4)
                   (write-char (if (<= j n)
                                   (char alphabet (ldb (byte 6 (* 6 (- 3 j))) v))
                                   #\=)
                               s)))))))

(defparameter +websocket-guid+ "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")

(defun websocket-accept-key (key)
  "Sec-WebSocket-Accept for the client's Sec-WebSocket-Key (RFC 6455 4.2.2)."
  (base64-encode (sha1 (map 'octets #'char-code (concatenate 'string key +websocket-guid+)))))

;;; ------------------------------------------------------------------
;;; The opening handshake

(define-condition websocket-handshake-failed (mqtt-error) ()
  (:report (lambda (c s)
             (format s "WebSocket handshake failed~@[: ~a~]" (error-message c)))))

(defun handshake-failed (control &rest args)
  (error 'websocket-handshake-failed :message (apply #'format nil control args)))

(defparameter +max-http-head+ 8192
  "Bytes an HTTP request or response head may take, so a peer that never ends
its headers cannot make us buffer without bound.")

(defun read-http-head (stream)
  "Read an HTTP head up to the empty line. Returns the start line and an alist
of (lowercase-name . value); repeated headers are joined with commas."
  (let ((lines '()) (line (make-string-output-stream)) (total 0) (cr nil))
    (loop
      (let ((b (read-byte stream nil nil)))
        (unless b (handshake-failed "connection closed during the handshake"))
        (when (> (incf total) +max-http-head+)
          (handshake-failed "HTTP head longer than ~d bytes" +max-http-head+))
        (cond ((and cr (= b 10))
               (let ((text (get-output-stream-string line)))
                 (when (zerop (length text)) (return))
                 (push text lines))
               (setf cr nil))
              (t (when cr (write-char #\Return line))
                 (setf cr (= b 13))
                 (unless cr (write-char (code-char b) line))))))
    (setf lines (nreverse lines))
    (unless lines (handshake-failed "empty HTTP head"))
    (let ((headers '()))
      (dolist (l (rest lines))
        (let ((colon (position #\: l)))
          (unless colon (handshake-failed "malformed header line ~s" l))
          (let* ((name (string-downcase (string-trim " " (subseq l 0 colon))))
                 (value (string-trim '(#\Space #\Tab) (subseq l (1+ colon))))
                 (old (assoc name headers :test #'string=)))
            (if old
                (setf (cdr old) (format nil "~a, ~a" (cdr old) value))
                (push (cons name value) headers)))))
      (values (first lines) headers))))

(defun header (headers name)
  (cdr (assoc name headers :test #'string=)))

(defun header-tokens (headers name)
  "The comma-separated tokens of a header, lowercased."
  (let ((value (header headers name)))
    (when value
      (loop for start = 0 then (1+ pos)
            for pos = (position #\, value :start start)
            for token = (string-downcase (string-trim '(#\Space #\Tab)
                                                      (subseq value start pos)))
            when (plusp (length token)) collect token
            while pos))))

(defun write-http-head (stream start-line headers)
  (let ((text (with-output-to-string (s)
                (format s "~a~c~c" start-line #\Return #\Linefeed)
                (loop for (name . value) in headers
                      do (format s "~a: ~a~c~c" name value #\Return #\Linefeed))
                (format s "~c~c" #\Return #\Linefeed))))
    (write-sequence (map 'octets #'char-code text) stream)
    (finish-output stream)))

(defun origin-allowed-p (origin allowed)
  "ALLOWED is NIL (any origin), a list of origins (compared without regard to
case), or a function of the origin. A request without an Origin header is not
from a browser and is always allowed."
  (cond ((null allowed) t)
        ((null origin) t)
        ((functionp allowed) (funcall allowed origin))
        (t (member origin allowed :test #'string-equal))))

(defun websocket-server-handshake (stream &key path allowed-origins)
  "Answer a client's opening handshake on STREAM. PATH, if a string, is the
only request path accepted; ALLOWED-ORIGINS is as for ORIGIN-ALLOWED-P.
Returns the request target (path and query) and the request headers, an alist
of (lowercase-name . value). Signals WEBSOCKET-HANDSHAKE-FAILED, after an HTTP
error response, if the request is not a WebSocket upgrade we accept."
  (multiple-value-bind (request headers) (read-http-head stream)
    (flet ((refuse (status reason &optional extra)
             (ignore-errors
              (write-http-head stream (format nil "HTTP/1.1 ~a" status)
                               (append extra '(("Connection" . "close")
                                               ("Content-Length" . "0")))))
             (handshake-failed "~a (~a)" reason request)))
      (let* ((parts (let ((sp1 (position #\Space request)))
                      (and sp1 (let ((sp2 (position #\Space request :start (1+ sp1))))
                                 (and sp2 (list (subseq request 0 sp1)
                                                (subseq request (1+ sp1) sp2)
                                                (subseq request (1+ sp2))))))))
             (target (second parts))
             (target-path (and target (subseq target 0 (position #\? target))))
             (key (header headers "sec-websocket-key"))
             (protocols (header-tokens headers "sec-websocket-protocol")))
        (unless (and parts (string= (first parts) "GET")
                     (string= (third parts) "HTTP/1.1"))
          (refuse "400 Bad Request" "not an HTTP/1.1 GET"))
        (when (and (stringp path) (string/= path target-path))
          (refuse "404 Not Found" (format nil "no WebSocket endpoint at ~a" target-path)))
        ;; A browser always sends Origin; refusing others stops pages on
        ;; other sites from using a visitor's browser to reach the broker
        ;; (cross-site WebSocket hijacking).
        (unless (origin-allowed-p (header headers "origin") allowed-origins)
          (refuse "403 Forbidden" (format nil "origin ~a not allowed" (header headers "origin"))))
        (unless (and (member "websocket" (header-tokens headers "upgrade") :test #'string=)
                     (member "upgrade" (header-tokens headers "connection") :test #'string=)
                     key)
          (refuse "400 Bad Request" "not a WebSocket upgrade"))
        (unless (equal (header headers "sec-websocket-version") "13")
          (refuse "426 Upgrade Required" "unsupported WebSocket version"
                  '(("Sec-WebSocket-Version" . "13"))))
        ;; A client offers "mqtt" (MQTT-6.0.0-3) and we select it
        ;; (MQTT-6.0.0-4). A client offering no subprotocol is accepted.
        (when (and protocols (not (member "mqtt" protocols :test #'string=)))
          (refuse "400 Bad Request" "subprotocol mqtt not offered"))
        (write-http-head stream "HTTP/1.1 101 Switching Protocols"
                         (append '(("Upgrade" . "websocket") ("Connection" . "Upgrade"))
                                 (list (cons "Sec-WebSocket-Accept"
                                             (websocket-accept-key key)))
                                 (when protocols '(("Sec-WebSocket-Protocol" . "mqtt")))))
        (values target headers)))))

(defparameter +reserved-websocket-headers+
  '("host" "upgrade" "connection" "sec-websocket-key" "sec-websocket-version"
    "sec-websocket-protocol" "sec-websocket-extensions")
  "Headers the handshake sets itself.")

(defun check-header (name value)
  "Refuse a header that would break the request: a CR or LF anywhere (header
injection), a name that is empty or has a colon or space, or one the
handshake sets itself."
  (flet ((bad (what) (error 'mqtt-error :message (format nil "invalid WebSocket header ~a: ~s"
                                                           what (cons name value)))))
    (unless (and (stringp name) (stringp value)) (bad "(not strings)"))
    (when (or (zerop (length name)) (find-if (lambda (c) (member c '(#\: #\Space #\Tab))) name))
      (bad "name"))
    (when (find-if (lambda (c) (member c '(#\Return #\Linefeed))) (concatenate 'string name value))
      (bad "(CR or LF)"))
    (when (member name +reserved-websocket-headers+ :test #'string-equal)
      (bad "(set by the handshake)"))))

(defun websocket-client-handshake (stream host port path tls &optional extra-headers)
  "Perform the opening handshake as a client, adding EXTRA-HEADERS, an alist
of (name . value). Signals WEBSOCKET-HANDSHAKE-FAILED if the server does not
accept it."
  (loop for (name . value) in extra-headers do (check-header name value))
  (let ((key (base64-encode (random-octets 16)))
        (host-name (if (find #\: host) (format nil "[~a]" host) host)))  ; IPv6
    (write-http-head stream (format nil "GET ~a HTTP/1.1" path)
                     (append
                      (list (cons "Host" (if (= port (if tls 443 80))
                                             host-name
                                             (format nil "~a:~d" host-name port)))
                            '("Upgrade" . "websocket")
                            '("Connection" . "Upgrade")
                            (cons "Sec-WebSocket-Key" key)
                            '("Sec-WebSocket-Version" . "13")
                            '("Sec-WebSocket-Protocol" . "mqtt"))
                      extra-headers))
    (multiple-value-bind (status headers) (read-http-head stream)
      (unless (and (>= (length status) 12) (string= (subseq status 9 12) "101"))
        (handshake-failed "server answered ~s" status))
      (unless (equal (header headers "sec-websocket-accept") (websocket-accept-key key))
        (handshake-failed "wrong Sec-WebSocket-Accept"))
      (let ((protocol (header headers "sec-websocket-protocol")))
        (when (and protocol (string-not-equal protocol "mqtt"))
          (handshake-failed "server chose subprotocol ~s" protocol))))))

;;; ------------------------------------------------------------------
;;; Framing (RFC 6455 section 5)

(defclass websocket-stream (sb-gray:fundamental-binary-input-stream
                            sb-gray:fundamental-binary-output-stream)
  ((inner :initarg :inner :reader ws-inner)
   ;; :CLIENT masks what it sends and requires unmasked frames; :SERVER the
   ;; reverse (RFC 6455 5.1).
   (role :initarg :role :reader ws-role)
   ;; Serializes all output to the inner stream, writes and flushes: data
   ;; frames from senders, pongs and close echoes from the reader.
   (write-lock :initform (bt:make-lock "mqtt5 websocket") :reader ws-write-lock)
   ;; The data frame being read: payload bytes left, mask key, offset.
   (remaining :initform 0 :accessor ws-remaining)
   (mask :initform nil :accessor ws-mask)
   (mask-offset :initform 0 :accessor ws-mask-offset)
   (eof :initform nil :accessor ws-eof)
   ;; Set once a Close frame has gone out, ours or an echo of the peer's.
   (close-sent :initform nil :accessor ws-close-sent)
   ;; The status our Close frame carries: 1000, or why we gave up on the peer.
   (close-code :initform 1000 :accessor ws-close-code)))

(defmethod stream-element-type ((s websocket-stream)) 'octet)

(defmethod open-stream-p ((s websocket-stream)) (open-stream-p (ws-inner s)))

(defmethod close ((s websocket-stream) &key abort)
  (close (ws-inner s) :abort abort))

(defun ws-lost (control &rest args)
  (error 'connection-lost :message (apply #'format nil control args)))

(defun ws-fail (s code control &rest args)
  "The peer broke the WebSocket protocol: our Close frame will carry CODE
(RFC 6455 7.4.1)."
  (setf (ws-close-code s) code)
  (apply #'ws-lost control args))

(defun ws-skip-octets (s n)
  "Read and discard N octets of frame payload."
  (let ((buf (make-octets (min n 4096))))
    (loop while (plusp n)
          do (let ((got (read-sequence buf (ws-inner s) :end (min n (length buf)))))
               (when (zerop got) (ws-lost "end of stream inside a WebSocket frame"))
               (decf n got)))))

(defun ws-read-octets (s n)
  "Read exactly N octets of a frame header or control payload."
  (let ((v (make-octets n)) (got 0))
    (loop while (< got n)
          do (let ((pos (read-sequence v (ws-inner s) :start got)))
               (when (= pos got) (ws-lost "end of stream inside a WebSocket frame"))
               (setf got pos)))
    v))

(defun unmask (octets mask offset start end)
  (when mask
    (loop for i from start below end
          for j from offset
          do (setf (aref octets i) (logxor (aref octets i) (aref mask (logand j 3)))))))

(defun ws-write-frame (s opcode payload &key (start 0) (end (length payload)) flush)
  "Send one complete frame."
  (let* ((n (- end start))
         (client (eq (ws-role s) :client))
         (header (make-array 14 :element-type 'octet :fill-pointer 0))
         (mask (and client (random-octets 4))))
    (vector-push (logior #x80 opcode) header)
    (flet ((len-byte (b) (vector-push (logior (if client #x80 0) b) header)))
      (cond ((< n 126) (len-byte n))
            ((< n 65536) (len-byte 126)
             (vector-push (ldb (byte 8 8) n) header) (vector-push (ldb (byte 8 0) n) header))
            (t (len-byte 127)
               (loop for i from 7 downto 0 do (vector-push (ldb (byte 8 (* 8 i)) n) header)))))
    (when mask (loop for b across mask do (vector-push b header)))
    (bt:with-lock-held ((ws-write-lock s))
      (let ((inner (ws-inner s)))
        (write-sequence header inner)
        (if mask
            (let ((masked (subseq payload start end)))
              (unmask masked mask 0 0 n)
              (write-sequence masked inner))
            (write-sequence payload inner :start start :end end))
        (when flush (finish-output inner))))))

(defun ws-next-data-frame (s)
  "Read frames until one with data. Answers pings and closes on the way.
Returns NIL at the end of the stream or after a close frame."
  (loop
    (when (ws-eof s) (return nil))
    (let ((b0 (read-byte (ws-inner s) nil nil)))
      (unless b0
        (setf (ws-eof s) t)
        (return nil))
      (let* ((b1 (aref (ws-read-octets s 1) 0))
             (opcode (logand b0 #x0F))
             (masked (logbitp 7 b1))
             (len (logand b1 #x7F)))
        (unless (zerop (logand b0 #x70))
          (ws-fail s 1002 "WebSocket frame with reserved bits set"))
        ;; Client frames are masked, server frames are not (RFC 6455 5.1).
        (unless (eq masked (eq (ws-role s) :server))
          (ws-fail s 1002 "WebSocket frame ~:[not ~;~]masked" masked))
        (setf len (case len
                    (126 (let ((v (ws-read-octets s 2))) (logior (ash (aref v 0) 8) (aref v 1))))
                    (127 (let ((v (ws-read-octets s 8)))
                           (reduce (lambda (acc b) (logior (ash acc 8) b)) v :initial-value 0)))
                    (t len)))
        (let ((mask (and masked (ws-read-octets s 4))))
          (case opcode
            ((0 2)                      ; continuation, binary
             (cond ((zerop len))
                   ;; Once our Close is out, data from the peer is no longer
                   ;; acted on (RFC 6455 1.4): say, packets after the
                   ;; broker's DISCONNECT.
                   ((ws-close-sent s) (ws-skip-octets s len))
                   (t (setf (ws-remaining s) len (ws-mask s) mask (ws-mask-offset s) 0)
                      (return t))))
            (1 (ws-fail s 1003 "MQTT packet in a WebSocket text frame (MQTT-6.0.0-1)"))
            ((8 9 10)
             (when (or (> len 125) (not (logbitp 7 b0)))
               (ws-fail s 1002 "malformed WebSocket control frame"))
             (let ((payload (ws-read-octets s len)))
               (unmask payload mask 0 0 len)
               (case opcode
                 (8 (setf (ws-eof s) t)
                  (unless (ws-close-sent s)
                    (setf (ws-close-sent s) t)
                    ;; Echo the status code, as RFC 6455 5.5.1 asks.
                    (ignore-errors (ws-write-frame s 8 payload :end (min len 2) :flush t)))
                  (return nil))
                 (9 (ws-write-frame s 10 payload :flush t)))))
            (t (ws-fail s 1002 "unknown WebSocket opcode ~d" opcode))))))))

(defun ws-ensure-data (s)
  (or (plusp (ws-remaining s)) (ws-next-data-frame s)))

(defmethod sb-gray:stream-read-byte ((s websocket-stream))
  (if (ws-ensure-data s)
      (let ((b (read-byte (ws-inner s) nil nil)))
        (unless b (ws-lost "end of stream inside a WebSocket frame"))
        (decf (ws-remaining s))
        (let ((mask (ws-mask s)))
          (prog1 (if mask (logxor b (aref mask (logand (ws-mask-offset s) 3))) b)
            (incf (ws-mask-offset s)))))
      :eof))

(defmethod sb-gray:stream-read-sequence ((s websocket-stream) seq &optional (start 0) end)
  ;; May return short, at a frame boundary or when the inner stream does;
  ;; READ-PACKET loops until it has the whole packet.
  (let ((end (or end (length seq))))
    (if (or (>= start end) (not (ws-ensure-data s)))
        start
        (let* ((want (min (ws-remaining s) (- end start)))
               (pos (read-sequence seq (ws-inner s) :start start :end (+ start want)))
               (got (- pos start)))
          (unmask seq (ws-mask s) (ws-mask-offset s) start pos)
          (incf (ws-mask-offset s) got)
          (decf (ws-remaining s) got)
          pos))))

(defmethod sb-gray:stream-listen ((s websocket-stream))
  ;; True only when data-frame payload is waiting, so the polled transport
  ;; does not start a packet read on a lone ping.
  (cond ((ws-eof s) nil)
        ((plusp (ws-remaining s)) (listen (ws-inner s)))
        (t (loop while (listen (ws-inner s))
                 do (unless (ws-next-data-frame s) (return nil))
                    (when (plusp (ws-remaining s)) (return t))))))

(defun ws-check-open (s)
  ;; No data frames after a Close frame (RFC 6455 5.5.1).
  (when (ws-close-sent s)
    (ws-lost "the WebSocket connection is closing")))

(defmethod sb-gray:stream-write-sequence ((s websocket-stream) seq &optional (start 0) end)
  ;; One binary frame per call. An MQTT packet may span frames (MQTT-6.0.0-2),
  ;; and TRANSPORT-SEND-OCTETS writes in chunks so the write timeout sees
  ;; progress.
  (ws-check-open s)
  (let ((end (or end (length seq))))
    (when (< start end)
      (ws-write-frame s 2 seq :start start :end end))
    seq))

(defmethod sb-gray:stream-write-byte ((s websocket-stream) byte)
  (ws-check-open s)
  (ws-write-frame s 2 (make-octets 1 :initial-element byte))
  byte)

(defmethod stream-send-close ((s websocket-stream) code)
  ;; If the peer's Close was already echoed, the closing handshake only waits
  ;; for the peer to close the connection.
  (unless (ws-close-sent s)
    (setf (ws-close-sent s) t)
    (let ((code (or code (ws-close-code s))))
      (ws-write-frame s 8 (make-array 2 :element-type 'octet
                                     :initial-contents (list (ldb (byte 8 8) code)
                                                             (ldb (byte 8 0) code))))))
  t)

;;; The reader thread writes too (pongs, close echoes), so every use of the
;;; inner stream's output side, flushes included, takes the write lock: an
;;; SBCL fd-stream's output buffer is not safe for concurrent use, and a
;;; flush racing a write sent buffered bytes twice.

(defmethod sb-gray:stream-finish-output ((s websocket-stream))
  (bt:with-lock-held ((ws-write-lock s))
    (finish-output (ws-inner s))))

(defmethod sb-gray:stream-force-output ((s websocket-stream))
  (bt:with-lock-held ((ws-write-lock s))
    (force-output (ws-inner s))))

;;; ------------------------------------------------------------------
;;; Transports

(defun websocket-upgrade (transport &key server path host port tls allowed-origins headers)
  "Run the opening handshake on TRANSPORT's stream and switch the transport
to WebSocket framing. On a server, PATH (a string) restricts the request path
and ALLOWED-ORIGINS the Origin; returns the request target and headers. On a
client, PATH is the path to request from HOST:PORT, with HEADERS added."
  (let ((stream (transport-stream transport)))
    (multiple-value-prog1
        (if server
            (websocket-server-handshake stream :path path :allowed-origins allowed-origins)
            (websocket-client-handshake stream host port path tls headers))
      (setf (transport-stream transport)
            (make-instance 'websocket-stream :inner stream
                                             :role (if server :server :client))))))
