;;;; support.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5/tests)

(defun run-tests ()
  "Run the whole suite. Returns true if every test passed."
  (let ((results (run 'mqtt5)))
    (explain! results)
    (results-status results)))

(defun octets (&rest bytes)
  (coerce bytes '(simple-array (unsigned-byte 8) (*))))

(defun hex (octets)
  (format nil "~{~2,'0x~^ ~}" (coerce octets 'list)))

(defun roundtrip (packet)
  "Encode PACKET, decode it, and return the decoded packet and both encodings."
  (let* ((wire (encode-packet packet))
         (decoded (decode-packet-octets wire)))
    (values decoded wire (encode-packet decoded))))

(defmacro signals-reason ((code) &body body)
  "Assert BODY signals an MQTT-PROTOCOL-VIOLATION with reason CODE."
  `(let ((got (handler-case (progn ,@body nil)
                (mqtt-protocol-violation (e) (error-reason-code e)))))
     (is (eql ,code got) "expected reason 0x~2,'0x, got ~s" ,code got)))

(defun wait-until (predicate &key (timeout 5) (interval 0.02))
  (let ((deadline (+ (get-internal-real-time)
                     (* timeout internal-time-units-per-second))))
    (loop
      (let ((v (funcall predicate)))
        (when v (return v)))
      (when (> (get-internal-real-time) deadline) (return nil))
      (sleep interval))))

(defun receive-all (client &key (timeout 0.5) (max 1000))
  "Collect messages until none arrives for TIMEOUT seconds."
  (loop repeat max
        for m = (receive-message client :timeout timeout)
        while m collect m))

(defun payloads (messages)
  (mapcar #'message-payload-string messages))

(defvar *port* nil)
(defvar *broker* nil)

(defmacro with-test-broker ((&rest args) &body body)
  "Run BODY with a broker on a free local port; *PORT* is bound to it."
  (let ((b (gensym "BROKER")))
    `(with-broker (,b :listeners '((:host "127.0.0.1" :port 0)) ,@args)
       (let ((*port* (broker-listener-port ,b))
             (*broker* ,b))
         (declare (ignorable *broker*))
         ,@body))))


(defun test-client (&rest args)
  (apply #'make-client :host "127.0.0.1" :port *port* args))

(defmacro with-test-client ((var &rest args) &body body)
  `(let ((,var (test-client ,@args)))
     (connect ,var)
     (unwind-protect (progn ,@body)
       (ignore-errors (disconnect ,var)))))

(defun kill-connection (client)
  "Drop the client's TCP connection without a DISCONNECT, as a crash would."
  (transport-shutdown (client-transport client)))

(defun broker-conn-for (broker client-id)
  (with-broker-lock (broker)
    (loop for c being the hash-keys of (broker-connections broker)
          when (equal (conn-client-id c) client-id) return c)))

;;; Raw socket access, for sending packets the client API refuses to build.

;;; Log lines, for failure messages about intermittent problems.

(defvar *collected-log* nil
  "While WITH-COLLECTED-LOG runs, a cell holding the log lines, newest first.")

(defvar *collected-log-lock* (bt:make-lock "collected log"))

(defmacro with-collected-log (() &body body)
  "Run BODY with every LOG-EVENT recorded for COLLECTED-LOG, from any thread."
  (let ((saved (gensym)))
    `(let ((,saved mqtt5:*log-function*))
       (setf *collected-log* (list '())
             mqtt5:*log-function*
             (let ((cell *collected-log*))
               (lambda (level control &rest args)
                 (let ((line (format nil "~(~a~) ~a: ~?" level
                                     (bt:thread-name (bt:current-thread)) control args)))
                   (bt:with-lock-held (*collected-log-lock*)
                     (push line (car cell)))))))
       (unwind-protect (progn ,@body)
         (setf mqtt5:*log-function* ,saved)))))

(defun collected-log (&optional clear)
  "The log lines recorded so far, oldest first. CLEAR starts afresh."
  (when *collected-log*
    (bt:with-lock-held (*collected-log-lock*)
      (prog1 (reverse (car *collected-log*))
        (when clear (setf (car *collected-log*) '()))))))

(defmacro with-raw-connection ((stream &key (host "127.0.0.1") (port '*port*)) &body body)
  (let ((sock (gensym)))
    `(let* ((,sock (usocket:socket-connect ,host ,port :element-type '(unsigned-byte 8)))
            (,stream (usocket:socket-stream ,sock)))
       (unwind-protect (progn ,@body)
         (ignore-errors (usocket:socket-close ,sock))))))

(defun raw-send (stream thing)
  (if (typep thing 'mqtt5:packet)
      (write-packet thing stream)
      (progn (write-sequence thing stream) (finish-output stream))))

(defun raw-read (stream)
  (handler-case (read-packet stream)
    (error () :closed)))

(defun raw-read-octets (stream n)
  (let ((v (make-array n :element-type '(unsigned-byte 8))))
    (let ((got (handler-case (read-sequence v stream) (error () 0))))
      (subseq v 0 got))))

(defun raw-connect (stream &rest initargs)
  (raw-send stream (apply #'make-instance 'connect-packet initargs))
  (raw-read stream))

;;; A scripted fake server, for client edge cases our broker never produces.

(defun accept-unless-stopped (listener stopped)
  "Accept a connection on LISTENER, or return NIL once STOPPED (a function of
no arguments) returns true. Whoever stops the accepting thread must join it
before closing LISTENER: on Linux, closing a listening socket does not wake a
thread blocked in accept, and once its descriptor is reused that thread
accepts connections meant for someone else, such as a broker in a later test."
  (loop
    (when (funcall stopped) (return nil))
    (when (usocket:wait-for-input listener :timeout 0.1 :ready-only t)
      (return (usocket:socket-accept listener :element-type '(unsigned-byte 8))))))

(defmacro with-fake-server ((port-var stream-var) script &body body)
  "Accept one connection on a free port and run SCRIPT (forms using
STREAM-VAR) in a thread while BODY runs."
  (let ((listener (gensym)) (thread (gensym)) (sock (gensym)) (done (gensym)))
    `(let* ((,listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                            :element-type '(unsigned-byte 8)))
            (,port-var (usocket:get-local-port ,listener))
            (,done nil)
            (,thread (bt:make-thread
                      (lambda ()
                        (let ((,sock (accept-unless-stopped ,listener (lambda () ,done))))
                          (when ,sock
                            (unwind-protect
                                 (let ((,stream-var (usocket:socket-stream ,sock)))
                                   (ignore-errors ,script))
                              (ignore-errors (usocket:socket-close ,sock))))))
                      :name "fake server")))
       (unwind-protect (progn ,@body)
         ;; See ACCEPT-UNLESS-STOPPED: the listener is closed only after the
         ;; thread has stopped accepting.
         (setf ,done t)
         (mqtt5::join-quietly ,thread 3)
         (ignore-errors (usocket:socket-close ,listener))))))

(defun fake-accept (stream &rest connack-initargs)
  "Read CONNECT and answer with CONNACK."
  (let ((p (read-packet stream)))
    (write-packet (apply #'make-instance 'connack-packet connack-initargs) stream)
    p))

;;; External tools

(defun program-available-p (name)
  (ignore-errors
   (zerop (nth-value 2 (uiop:run-program (list "sh" "-c" (format nil "command -v ~a" name))
                                         :ignore-error-status t)))))

(defvar *pki-dir* nil)

(defun pki-file (name)
  (namestring (merge-pathnames name *pki-dir*)))

(defun ensure-pki ()
  "Create a CA, a server certificate for localhost/127.0.0.1 and a client
certificate with openssl, plus a rogue CA and client certificate, and a second
CA (ca2) with a second server certificate (server2, CN localhost-2). Returns
the directory, or NIL without openssl."
  (or *pki-dir*
      (when (program-available-p "openssl")
        (let* ((dir (uiop:ensure-directory-pathname
                     (format nil "~a/mqtt5-test-pki-~d/"
                             (string-right-trim "/" (namestring (uiop:temporary-directory)))
                             (random 1000000000 (make-random-state t)))))
               (d (namestring dir)))
          (ensure-directories-exist dir)
          (uiop:run-program
           (list "sh" "-c"
                 (format nil "set -e; cd '~a'
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 365 -subj '/CN=mqtt5 test CA' -out ca.crt -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl ecparam -name prime256v1 -genkey -noout -out server.key
openssl req -new -key server.key -subj '/CN=localhost' -out server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\\nextendedKeyUsage=serverAuth\\nbasicConstraints=CA:FALSE\\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -sha256 -extfile server.ext -out server.crt
openssl ecparam -name prime256v1 -genkey -noout -out client.key
openssl req -new -key client.key -subj '/CN=mqtt5-client' -out client.csr
printf 'extendedKeyUsage=clientAuth\\nbasicConstraints=CA:FALSE\\n' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -sha256 -extfile client.ext -out client.crt
openssl ecparam -name prime256v1 -genkey -noout -out rogue-ca.key
openssl req -x509 -new -key rogue-ca.key -sha256 -days 365 -subj '/CN=rogue CA' -out rogue-ca.crt -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl ecparam -name prime256v1 -genkey -noout -out rogue-client.key
openssl req -new -key rogue-client.key -subj '/CN=mqtt5-client' -out rogue-client.csr
openssl x509 -req -in rogue-client.csr -CA rogue-ca.crt -CAkey rogue-ca.key -CAcreateserial -days 365 -sha256 -extfile client.ext -out rogue-client.crt
openssl ecparam -name prime256v1 -genkey -noout -out ca2.key
openssl req -x509 -new -key ca2.key -sha256 -days 365 -subj '/CN=mqtt5 test CA 2' -out ca2.crt -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl ecparam -name prime256v1 -genkey -noout -out server2.key
openssl req -new -key server2.key -subj '/CN=localhost-2' -out server2.csr
openssl x509 -req -in server2.csr -CA ca2.crt -CAkey ca2.key -CAcreateserial -days 365 -sha256 -extfile server.ext -out server2.crt
chmod 755 . ; chmod 644 *" d))
           :output nil :error-output nil)
          (setf *pki-dir* dir)))))

(defun clear-tls-session-cache ()
  "pure-tls resumes TLS 1.3 sessions per host name across connections; tests
that expect a full handshake start from an empty cache."
  (let ((fn (find-symbol "SESSION-TICKET-CACHE-CLEAR" "PURE-TLS")))
    (when (and fn (fboundp fn)) (funcall fn))))

;;; Running mosquitto

(defun free-port ()
  (let ((l (usocket:socket-listen "127.0.0.1" 0 :reuse-address t)))
    (prog1 (usocket:get-local-port l) (usocket:socket-close l))))

(defmacro with-mosquitto ((port-var &key tls websocket) &body body)
  "Run mosquitto on a free port for BODY. TLS (requires ENSURE-PKI) enables a
TLS listener that requires client certificates. WEBSOCKET makes the listener
carry MQTT over WebSocket."
  (let ((proc (gensym)) (conf (gensym)))
    `(let* ((,port-var (free-port))
            (,conf (format nil "~a/mqtt5-mosquitto-~d.conf"
                           (string-right-trim "/" (namestring (uiop:temporary-directory)))
                           ,port-var))
            (,proc nil))
       (with-open-file (out ,conf :direction :output :if-exists :supersede)
         (format out "listener ~d 127.0.0.1~%allow_anonymous true~%persistence false~%"
                 ,port-var)
         (when ,websocket
           (format out "protocol websockets~%"))
         (when ,tls
           (format out "cafile ~a~%certfile ~a~%keyfile ~a~%require_certificate true~%"
                   (pki-file "ca.crt") (pki-file "server.crt") (pki-file "server.key"))))
       (setf ,proc (uiop:launch-program (list "mosquitto" "-c" ,conf)
                                        :output nil :error-output nil))
       (unwind-protect
            (progn
              (wait-until (lambda ()
                            (ignore-errors
                             (usocket:socket-close
                              (usocket:socket-connect "127.0.0.1" ,port-var))
                             t)))
              ,@body)
         (ignore-errors (uiop:terminate-process ,proc))
         (ignore-errors (uiop:wait-process ,proc))
         (ignore-errors (delete-file ,conf))))))

;;; A binary input stream whose READ-SEQUENCE returns early

;;; READ-SEQUENCE on an SBCL fd-stream blocks until the sequence is full, so a
;;; socket or a file never shows READ-PACKET a short read. A TLS stream does:
;;; pure-tls returns what it has when the next record has not arrived. This
;;; stream does the same deterministically, handing out at most CHUNK octets
;;; for each READ-SEQUENCE call.

#+sbcl
(defclass short-read-stream (sb-gray:fundamental-binary-input-stream)
  ((data :initarg :data :reader short-read-data)
   (pos :initform 0 :accessor short-read-pos)
   (chunk :initarg :chunk :reader short-read-chunk)))

#+sbcl
(defmethod stream-element-type ((stream short-read-stream))
  '(unsigned-byte 8))

#+sbcl
(defmethod sb-gray:stream-read-byte ((stream short-read-stream))
  (let ((data (short-read-data stream))
        (pos (short-read-pos stream)))
    (cond ((< pos (length data))
           (setf (short-read-pos stream) (1+ pos))
           (aref data pos))
          (t :eof))))

#+sbcl
(defmethod sb-gray:stream-read-sequence ((stream short-read-stream) seq
                                         &optional (start 0) end)
  (let* ((data (short-read-data stream))
         (pos (short-read-pos stream))
         (count (min (short-read-chunk stream)
                     (- (or end (length seq)) start)
                     (- (length data) pos))))
    (replace seq data :start1 start :end1 (+ start count) :start2 pos)
    (setf (short-read-pos stream) (+ pos count))
    (+ start count)))

#+sbcl
(defun make-short-read-stream (octets chunk)
  "A binary input stream over OCTETS whose READ-SEQUENCE transfers at most
CHUNK octets per call."
  (make-instance 'short-read-stream :data octets :chunk chunk))
