;;;; transport.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Byte transports: plain TCP via usocket, and TLS through a pluggable
;;;; backend (see src/tls/). A transport is read by exactly one thread; any
;;;; thread may send, serialized by the transport's send lock.
;;;;
;;;; IO modes:
;;;;   :FULL-DUPLEX  the reader blocks in READ-PACKET while other threads write.
;;;;   :POLLED       the stream must not be read and written concurrently (as
;;;;                 with an OpenSSL SSL object). The reader polls the socket,
;;;;                 then reads under the same lock writers use. Requires LISTEN
;;;;                 on the stream to be non-blocking.
;;;;
;;;; Ownership: only the reader thread calls TRANSPORT-CLOSE, after its loop
;;;; has ended. Other threads use TRANSPORT-SHUTDOWN to wake it.

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; TLS configuration and backends

(defstruct (tls-options (:constructor %make-tls-options))
  backend
  verify
  ca-file
  ca-directory
  certificate
  key
  key-password
  hostname
  alpn-protocols
  ;; What a server handshake needs, loaded and checked once by the backend
  ;; (SERVER-TLS-STATE). Never shared between options objects.
  (server-state nil))

(defun make-tls-options (&key backend (verify :default) ca-file ca-directory
                           certificate key key-password hostname alpn-protocols)
  "TLS settings for a client connection or a broker listener.

BACKEND        :CL+SSL, :PURE-TLS, or NIL for *DEFAULT-TLS-BACKEND*.
VERIFY         Client side: true (default) verifies the server certificate and
               host name; NIL disables verification.
               Server side: NIL (default) requests no client certificate,
               :OPTIONAL verifies one if presented, :REQUIRED demands one.
CA-FILE        PEM file of trusted CA certificates (else the system store).
CA-DIRECTORY   Directory of trusted CA certificates.
CERTIFICATE    PEM certificate chain file (server certificate, or client
               certificate for mutual TLS).
KEY            PEM private key file for CERTIFICATE.
KEY-PASSWORD   Password for an encrypted KEY (cl+ssl only).
HOSTNAME       Client side: name to verify and send in SNI, overriding the
               host connected to.
ALPN-PROTOCOLS List of ALPN protocol name strings."
  (%make-tls-options :backend backend :verify verify :ca-file ca-file
                     :ca-directory ca-directory :certificate certificate :key key
                     :key-password key-password :hostname hostname
                     :alpn-protocols alpn-protocols))

(defun ensure-tls-options (tls)
  (etypecase tls
    (tls-options tls)
    ((eql t) (make-tls-options))
    (list (apply #'make-tls-options tls))))

(defun client-verify-mode (options)
  (let ((v (tls-options-verify options)))
    (cond ((eq v :default) :required)
          ((null v) nil)
          ((eq v :optional) :optional)
          (t :required))))

(defun server-verify-mode (options)
  (let ((v (tls-options-verify options)))
    (cond ((member v '(:default nil :none)) nil)
          ((eq v :optional) :optional)
          (t :required))))

(defvar *tls-backends* '()
  "Alist of (name . backend-object) for loaded TLS backends.")

(defvar *default-tls-backend* nil
  "Name of the TLS backend used when TLS-OPTIONS do not name one. NIL means the
first backend that was loaded.")

(defun register-tls-backend (name backend)
  (setf *tls-backends* (cons (cons name backend) (remove name *tls-backends* :key #'car)))
  name)

(defun available-tls-backends ()
  (reverse (mapcar #'car *tls-backends*)))

(defun find-tls-backend (name)
  (let ((name (or name *default-tls-backend* (car (car (last *tls-backends*))))))
    (or (cdr (assoc name *tls-backends*))
        (error 'tls-backend-unavailable :message name))))

(defgeneric tls-backend-client-stream (backend socket options hostname)
  (:documentation "Perform a client TLS handshake over usocket SOCKET. Returns the
binary TLS stream and the IO mode (:FULL-DUPLEX or :POLLED)."))

(defgeneric tls-backend-server-stream (backend socket options)
  (:documentation "Perform a server TLS handshake over usocket SOCKET. Returns the
binary TLS stream and the IO mode."))

(defgeneric tls-backend-prepare-server (backend options)
  (:documentation "Load and check everything a server handshake with OPTIONS
needs (certificate chain, private key, CA certificates), signalling an error if
any of it is missing or unusable, including a key that does not match the
certificate. Returns a backend-specific object, which SERVER-TLS-STATE keeps
in OPTIONS for TLS-BACKEND-SERVER-STREAM."))

(defvar *tls-prepare-lock* (bt:make-lock "mqtt5 TLS prepare"))

(defun server-tls-state (options)
  "The backend's prepared server state for OPTIONS, preparing it on first use.
Files are read once per options object: to pick up changed files, prepare a
fresh copy (PREPARE-SERVER-TLS)."
  (or (tls-options-server-state options)
      (bt:with-lock-held (*tls-prepare-lock*)
        (or (tls-options-server-state options)
            (setf (tls-options-server-state options)
                  (tls-backend-prepare-server
                   (find-tls-backend (tls-options-backend options)) options))))))

(defun prepare-server-tls (tls)
  "A fresh TLS-OPTIONS for a listener, made from TLS (T, a TLS-OPTIONS or a
plist) with its certificate, key and CA files loaded and checked now. Signals
an error if they are unusable."
  (let ((options (copy-tls-options (ensure-tls-options tls))))
    (setf (tls-options-server-state options) nil)
    (server-tls-state options)
    options))

(defstruct (peer-certificate (:constructor make-peer-certificate (common-names fingerprint)))
  "The TLS peer's certificate, in a form independent of the TLS backend."
  (common-names '() :read-only t)   ; subject common names, strings
  (fingerprint nil :read-only t))   ; SHA-256 of the DER encoding, octets

(defmethod print-object ((c peer-certificate) stream)
  (print-unreadable-object (c stream :type t)
    (format stream "~{~a~^, ~}" (peer-certificate-common-names c))))

(defgeneric tls-backend-peer-certificate (backend stream)
  (:documentation "The peer's certificate as a PEER-CERTIFICATE, or NIL if it
presented none.")
  (:method (backend stream) (declare (ignore backend stream)) nil))

;;; ------------------------------------------------------------------
;;; Transports

(defclass transport ()
  ((socket :initarg :socket :reader transport-socket)
   ;; The stream packets are read from and written to: the socket's, the TLS
   ;; stream, or a WEBSOCKET-STREAM over either.
   (stream :initarg :stream :accessor transport-stream)
   ;; The socket or TLS stream, before any WebSocket framing.
   (base-stream :initarg :stream :reader transport-base-stream)
   (io-mode :initarg :io-mode :initform :full-duplex :reader transport-io-mode)
   (tls-backend :initarg :tls-backend :initform nil :reader transport-tls-backend)
   (send-lock :initform (bt:make-lock "mqtt5 transport") :reader transport-send-lock)
   (closed :initform nil :accessor transport-closed-p)
   (shut :initform nil :accessor transport-shut-p)
   (peer :initarg :peer :initform nil :reader transport-peer)
   ;; While a send is in progress, when it last made progress; else NIL.
   (send-progress :initform nil :accessor transport-send-progress)
   (write-timeout :initform nil :accessor transport-write-timeout)
   ;; Why TRANSPORT-SHUTDOWN was called, if the caller said: a condition.
   (shut-reason :initform nil :accessor transport-shut-reason)))

(defmethod print-object ((tr transport) stream)
  (print-unreadable-object (tr stream :type t :identity t)
    (format stream "~@[~a ~]~(~a~)~:[~; closed~]"
            (transport-peer tr) (transport-io-mode tr) (transport-closed-p tr))))

(defun socket-peer-string (sock)
  (ignore-errors
   (format nil "~a:~d"
           (let ((addr (usocket:get-peer-address sock)))
             (if (vectorp addr) (usocket:vector-quad-to-dotted-quad addr) addr))
           (usocket:get-peer-port sock))))

(defun transport-peer-certificate (transport)
  "The TLS peer's PEER-CERTIFICATE, or NIL (plain TCP, or no certificate)."
  (let ((backend (transport-tls-backend transport)))
    (and backend
         (ignore-errors (tls-backend-peer-certificate backend
                                                     (transport-base-stream transport))))))

(defun make-tcp-socket-transport (sock)
  (make-instance 'transport :socket sock :stream (usocket:socket-stream sock)
                            :io-mode :full-duplex :peer (socket-peer-string sock)))

(defun make-tls-socket-transport (sock options &key server hostname timeout)
  (let ((backend (find-tls-backend (tls-options-backend options))))
    (multiple-value-bind (stream mode)
        (with-timeout-watchdog (timeout (lambda ()
                                          (ignore-errors
                                           (usocket:socket-shutdown sock :io))))
          (if server
              (tls-backend-server-stream backend sock options)
              (tls-backend-client-stream backend sock options hostname)))
      (make-instance 'transport :socket sock :stream stream :io-mode mode
                                :tls-backend backend
                                :peer (socket-peer-string sock)))))

;;; Connecting. With a timeout, usocket 0.9.0's SOCKET-CONNECT on SBCL connects
;;; without blocking and polls getpeername until the socket has a peer. On
;;; Linux a refused connection leaves getpeername failing with ENOTCONN, which
;;; it takes for "still connecting", so a connection to a server that is down
;;; took the whole timeout instead of failing at once (30 s by default, per
;;; server of a failover list). On SBCL we wait for the socket to become
;;; writable ourselves and then ask it for its error (SO_ERROR).

#+sbcl
(defun socket-pending-errno (socket)
  "The socket's pending error (SO_ERROR): 0 once connected, else the errno."
  (sb-alien:with-alien ((err sb-alien:int 0)
                        (len (sb-alien:unsigned 32) (sb-alien:alien-size sb-alien:int :bytes)))
    (if (minusp (sb-alien:alien-funcall
                 (sb-alien:extern-alien "getsockopt"
                                        (function sb-alien:int sb-alien:int sb-alien:int
                                                  sb-alien:int (* sb-alien:int)
                                                  (* (sb-alien:unsigned 32))))
                 (sb-bsd-sockets:socket-file-descriptor socket)
                 sb-bsd-sockets-internal::sol-socket sb-bsd-sockets-internal::so-error
                 (sb-alien:addr err) (sb-alien:addr len)))
        (sb-alien:get-errno)
        err)))

#+sbcl
(defun connect-error (errno)
  (error (or (usocket::map-errno-error errno) 'usocket:socket-error) :socket nil))

(defun tcp-connect (host port timeout)
  "A usocket stream socket connected to HOST:PORT, with TCP_NODELAY. Signals a
USOCKET:SOCKET-ERROR if the connection fails, USOCKET:TIMEOUT-ERROR if it has
not been made in TIMEOUT seconds (NIL: no limit)."
  ;; :CONNECTION-TIMEOUT, not :TIMEOUT: usocket also makes :TIMEOUT the
  ;; stream's read timeout, which would drop any connection idle for longer
  ;; than the connect timeout even though keep alive is what bounds idleness.
  #-sbcl
  (usocket:socket-connect host port :element-type 'octet :connection-timeout timeout
                                    :nodelay t)
  #+sbcl
  (let* ((remote (first (usocket:get-hosts-by-name (usocket:host-to-hostname host))))
         (socket (make-instance (if (= 16 (length remote))
                                    'sb-bsd-sockets:inet6-socket
                                    'sb-bsd-sockets:inet-socket)
                                :type :stream :protocol :tcp))
         (ok nil))
    (unwind-protect
         (progn
           (setf (sb-bsd-sockets:sockopt-tcp-nodelay socket) t
                 (sb-bsd-sockets:non-blocking-mode socket) t)
           (handler-case (sb-bsd-sockets:socket-connect socket remote port)
             (sb-bsd-sockets:operation-in-progress ()
               (unless (sb-sys:wait-until-fd-usable
                        (sb-bsd-sockets:socket-file-descriptor socket) :output timeout)
                 (error 'usocket:timeout-error :socket nil))
               (let ((errno (socket-pending-errno socket)))
                 (unless (zerop errno) (connect-error errno))))
             (sb-bsd-sockets:socket-error (e)
               (connect-error (sb-bsd-sockets::socket-error-errno e))))
           (setf (sb-bsd-sockets:non-blocking-mode socket) nil)
           (prog1 (usocket::make-stream-socket
                   :socket socket
                   :stream (sb-bsd-sockets:socket-make-stream
                            socket :input t :output t :buffering :full
                                   :element-type 'octet :serve-events nil))
             (setf ok t)))
      (unless ok (ignore-errors (sb-bsd-sockets:socket-close socket :abort t))))))

(defun open-transport (host port &key tls (connect-timeout 30) websocket websocket-headers
                                     proxy)
  "Connect to HOST:PORT, with TLS if TLS is true (T, a TLS-OPTIONS, or a plist
of MAKE-TLS-OPTIONS arguments). WEBSOCKET, a request path, carries MQTT over
WebSocket (section 6), with WEBSOCKET-HEADERS added to the handshake. PROXY, a
PROXY, tunnels the connection through it (proxy.lisp)."
  (let ((sock (if proxy
                  (funcall 'open-proxy-tunnel proxy host port connect-timeout)
                  (tcp-connect host port connect-timeout)))
        (ok nil))
    (unwind-protect
         (let ((transport
                 (if tls
                     (let ((options (ensure-tls-options tls)))
                       (make-tls-socket-transport sock options
                                                  :hostname (or (tls-options-hostname options)
                                                                host)
                                                  :timeout connect-timeout))
                     (make-tcp-socket-transport sock))))
           (when websocket
             (with-timeout-watchdog (connect-timeout
                                     (lambda ()
                                       (ignore-errors (usocket:socket-shutdown sock :io))))
               (funcall 'websocket-upgrade transport :host host :port port
                                                    :path websocket :tls tls
                                                    :headers websocket-headers)))
           (setf ok t)
           transport)
      (unless ok (ignore-errors (usocket:socket-close sock))))))

(defconstant +send-chunk+ 16384
  "Bytes written between progress marks, for the write timeout.")

(defmacro with-transport-send ((stream transport) &body body)
  "Run BODY with STREAM bound to TRANSPORT's stream, under its send lock, with
send progress tracked for the write timeout. BODY should set progress with
MARK-SEND-PROGRESS between large writes. Signals CONNECTION-LOST if the
transport is closed or a write fails, including when the write timeout shuts
it down."
  `(call-with-transport-send ,transport (lambda (,stream) ,@body)))

(defun mark-send-progress (transport)
  (setf (transport-send-progress transport) (now)))

(defun call-with-transport-send (transport fn)
  (bt:with-lock-held ((transport-send-lock transport))
    (when (or (transport-closed-p transport) (transport-shut-p transport))
      (error 'connection-lost :message "transport is closed"))
    (handler-case
        (unwind-protect
             (progn
               (mark-send-progress transport)
               (multiple-value-prog1 (funcall fn (transport-stream transport))
                 (mark-send-progress transport)
                 (finish-output (transport-stream transport))))
          (setf (transport-send-progress transport) nil))
      (error (e)
        (setf (transport-shut-p transport) t)
        (ignore-errors (usocket:socket-shutdown (transport-socket transport) :io))
        (error (or (transport-shut-reason transport)
                   (make-condition 'connection-lost :message (princ-to-string e))))))))

(defun write-octets-in-chunks (transport stream octets)
  ;; In chunks, so a large packet going out slowly is not mistaken for a
  ;; stalled one.
  (loop for start from 0 below (length octets) by +send-chunk+
        do (mark-send-progress transport)
           (write-sequence octets stream
                           :start start
                           :end (min (length octets) (+ start +send-chunk+)))))

(defun transport-send-octets (transport octets)
  "Write OCTETS and flush. Signals CONNECTION-LOST if the transport is closed or
the write fails, including when the write timeout shuts it down."
  (with-transport-send (stream transport)
    (write-octets-in-chunks transport stream octets))
  octets)

(defconstant +send-batch-bytes+ 65536
  "Bytes TRANSPORT-SEND-OCTETS-LIST writes under one hold of the send lock.")

(defun transport-send-octets-list (transport list)
  "Write the octet vectors in LIST in order, as TRANSPORT-SEND-OCTETS would, but
flushing once per +SEND-BATCH-BYTES+ rather than once per vector: queued
packets go out in as few writes as the stream allows. The send lock is
released between groups, since a polled transport's reader needs it."
  (loop while list
        do (with-transport-send (stream transport)
             (loop with bytes = 0
                   while (and list (< bytes +send-batch-bytes+))
                   do (let ((octets (pop list)))
                        (write-octets-in-chunks transport stream octets)
                        (incf bytes (length octets)))))))

(defgeneric stream-send-close (stream code)
  (:documentation "Send STREAM's protocol-level close message, with status CODE
if the stream has a notion of one, and return true; after it, the stream
refuses further output but can still be read until the peer's answer. The
default does nothing and returns NIL.")
  (:method (stream code)
    (declare (ignore stream code))
    nil))

(defun transport-begin-close (transport &optional code)
  "Start closing TRANSPORT. If its stream has a close message (a WebSocket Close
frame, RFC 6455 5.5.1), send it with CODE (or the stream's own choice) and
return T: the reader then sees the end of the stream when the peer answers,
and closes the transport as usual. Otherwise, or if the message cannot be
sent, shut the transport down and return NIL."
  (or (ignore-errors
       (with-transport-send (stream transport)
         (stream-send-close stream code)))
      (progn (transport-shutdown transport) nil)))

;;; Write timeouts. A peer that stops reading leaves a sender blocked in the
;;; kernel indefinitely: TCP gives up only if the peer vanishes, and only after
;;; many minutes. One watchdog thread shuts down any watched transport whose
;;; current send has made no progress for its WRITE-TIMEOUT, which fails the
;;; send and wakes the reader, as a lost connection does.

(defvar *write-watch-lock* (bt:make-lock "mqtt5 write watchdog"))
(defvar *write-watched* '())
(defvar *write-watchdog* nil)

(defun watch-writes (transport seconds)
  "Shut TRANSPORT down if a send on it makes no progress for SECONDS. NIL
SECONDS does nothing. TRANSPORT-CLOSE stops watching."
  (when seconds
    (setf (transport-write-timeout transport) seconds)
    (bt:with-lock-held (*write-watch-lock*)
      (push transport *write-watched*)
      (unless (and *write-watchdog* (bt:thread-alive-p *write-watchdog*))
        (setf *write-watchdog*
              (bt:make-thread #'write-watchdog-loop :name "mqtt5 write watchdog")))))
  transport)

(defun write-watchdog-loop ()
  (loop
    (sleep 0.25)
    (let ((now (now)))
      (dolist (tr (bt:with-lock-held (*write-watch-lock*) (copy-list *write-watched*)))
        (let ((progress (transport-send-progress tr))
              (timeout (transport-write-timeout tr)))
          (when (and progress timeout (> (- now progress) timeout)
                     (not (transport-shut-p tr)))
            (log-event :warn "~a: no write progress for ~ds; closing" tr timeout)
            (transport-shutdown
             tr (make-condition 'connection-lost
                                :message (format nil "no write progress for ~ds" timeout)))))))))

(defun transport-send-packet (transport packet)
  (transport-send-octets transport (encode-packet packet)))

(defun socket-wait-readable (socket timeout)
  "Wait up to TIMEOUT seconds for SOCKET's descriptor to become readable.
This must not touch the socket's Lisp stream: USOCKET:WAIT-FOR-INPUT calls
LISTEN on it, and SBCL's fd-stream LISTEN can read bytes into the Lisp
buffer, where a TLS library reading the descriptor directly never sees them."
  #+sbcl
  (sb-sys:wait-until-fd-usable
   (sb-bsd-sockets:socket-file-descriptor (usocket:socket socket)) :input timeout)
  #-sbcl
  (usocket:wait-for-input socket :timeout timeout :ready-only t))

(defun transport-read-packet (transport &key maximum-packet-size)
  "Read the next packet, and its size in bytes. Returns NIL at end of stream or
after shutdown."
  (let ((stream (transport-stream transport)))
    (ecase (transport-io-mode transport)
      (:full-duplex
       (read-packet stream :maximum-packet-size maximum-packet-size))
      (:polled
       (let ((idle-spins 0))
         (loop
           (when (or (transport-shut-p transport) (transport-closed-p transport))
             (return nil))
           (let ((packet
                   (bt:with-lock-held ((transport-send-lock transport))
                     (when (listen stream)
                       (multiple-value-list
                        (read-packet stream :maximum-packet-size maximum-packet-size))))))
             (when packet
               (return (values-list packet))))
           (if (socket-wait-readable (transport-socket transport) 0.5)
               ;; Readable but no application data yet (a partial TLS record
               ;; or a post-handshake message). Avoid spinning.
               (when (> (incf idle-spins) 3)
                 (sleep 0.005))
               (setf idle-spins 0))))))))

(defun transport-shutdown (transport &optional reason)
  "Wake the reader and make further sends fail, without freeing anything.
REASON, a condition, is kept for the reader to report."
  (unless (transport-shut-p transport)
    (setf (transport-shut-reason transport) reason
          (transport-shut-p transport) t)
    (ignore-errors (usocket:socket-shutdown (transport-socket transport) :io))))

(defun transport-close (transport)
  "Release the transport. Only the reader thread (or the thread that opened the
transport, before a reader exists) may call this."
  (transport-shutdown transport)
  (when (transport-write-timeout transport)
    (bt:with-lock-held (*write-watch-lock*)
      (setf *write-watched* (delete transport *write-watched*))))
  (bt:with-lock-held ((transport-send-lock transport))
    (unless (transport-closed-p transport)
      (setf (transport-closed-p transport) t)
      (ignore-errors (close (transport-stream transport) :abort t))
      (ignore-errors (usocket:socket-close (transport-socket transport))))))

;;; ------------------------------------------------------------------
;;; Listening

(defun open-listener (host port)
  (usocket:socket-listen host port :reuse-address t :element-type 'octet :backlog 128))

(defun listener-socket-port (socket)
  (usocket:get-local-port socket))
