;;;; tls-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; The broker's TLS listener and the client, each with both backends.
;;;; Certificates are generated with openssl; the suite skips without it.

(in-package #:mqtt5/tests)

(def-suite tls :in mqtt5 :description "TLS with cl+ssl and pure-tls")
(in-suite tls)

(defun server-tls (backend &key (verify nil))
  (make-tls-options :backend backend :certificate (pki-file "server.crt")
                    :key (pki-file "server.key") :ca-file (pki-file "ca.crt")
                    :verify verify))

(defun client-tls (backend &key (cert t) (ca t) hostname)
  "CERT is T for the client certificate, :ROGUE for one from an untrusted CA,
or NIL."
  (apply #'make-tls-options :backend backend
         (append (when ca (list :ca-file (pki-file "ca.crt")))
                 (case cert
                   ((nil) nil)
                   (:rogue (list :certificate (pki-file "rogue-client.crt")
                                 :key (pki-file "rogue-client.key")))
                   (t (list :certificate (pki-file "client.crt")
                            :key (pki-file "client.key"))))
                 (when hostname (list :hostname hostname)))))

(defmacro with-tls-broker ((server-backend &key verify) &body body)
  `(with-broker (b :listeners (list (list :host "127.0.0.1" :port 0
                                          :tls (server-tls ,server-backend :verify ,verify))))
     (let ((*port* (broker-listener-port b)) (*broker* b))
       ,@body)))

(defun tls-roundtrip (client-backend &rest client-args)
  (clear-tls-session-cache)
  (let ((c (make-client :host "localhost" :port *port* :connect-timeout 10
                        :tls (apply #'client-tls client-backend client-args)
                        :client-id (format nil "tls-~(~a~)" client-backend))))
    (connect c)
    (unwind-protect
         (progn
           (subscribe c "tls/echo" :qos 1)
           (publish c "tls/echo" "secure" :qos 1)
           (let ((m (receive-message c :timeout 5)))
             (values (and m (message-payload-string m))
                     (transport-io-mode (client-transport c)))))
      (disconnect c))))

(test tls-matrix
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server)
          (dolist (client '(:cl+ssl :pure-tls))
            (multiple-value-bind (payload mode) (tls-roundtrip client :cert nil)
              (is (equal "secure" payload) "~a client -> ~a broker" client server)
              (is (eq mode (if (eq client :cl+ssl) :polled :full-duplex)))))))))

(test tls-mutual-authentication
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server :verify :required)
          (dolist (client '(:cl+ssl :pure-tls))
            (is (equal "secure" (tls-roundtrip client :cert t))
                "~a client with certificate -> ~a broker" client server)
            (signals error (tls-roundtrip client :cert nil)
              "~a client without certificate refused by ~a broker" client server)
            (signals error (tls-roundtrip client :cert :rogue)
              "~a client with an untrusted certificate refused by ~a broker"
              client server))))))

(test tls-server-verification
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (with-tls-broker (:cl+ssl)
        (dolist (client '(:cl+ssl :pure-tls))
          ;; Our CA is not in the system store.
          (signals error (tls-roundtrip client :cert nil :ca nil))
          ;; Certificate is for localhost / 127.0.0.1, not this name.
          (signals error (tls-roundtrip client :cert nil :hostname "mqtt.example.org"))))))

(test tls-larger-payloads
  ;; Exercise records and reads larger than one TLS record in both IO modes.
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (with-tls-broker (:pure-tls)
        (dolist (backend '(:cl+ssl :pure-tls))
          (clear-tls-session-cache)
          (let ((c (make-client :host "localhost" :port *port* :connect-timeout 10
                                :tls (client-tls backend :cert nil)
                                :client-id (format nil "big-~(~a~)" backend)))
                (payload (make-array 100000 :element-type '(unsigned-byte 8))))
            (dotimes (i (length payload)) (setf (aref payload i) (mod (* i 7) 256)))
            (connect c)
            (unwind-protect
                 (progn
                   (subscribe c "tls/big" :qos 1)
                   (dotimes (i 5) (publish c "tls/big" payload :qos 1))
                   (let ((ms (receive-all c :timeout 2)))
                     (is (= 5 (length ms)))
                     (is (every (lambda (m) (equalp payload (message-payload m))) ms))))
              (disconnect c)))))))

(test tls-repeated-and-concurrent-traffic
  ;; Regression: in :POLLED mode, waiting with USOCKET:WAIT-FOR-INPUT let
  ;; SBCL's fd-stream buffer TLS bytes that OpenSSL never saw, intermittently
  ;; stalling a connection. Repeat handshakes, and push traffic both ways on
  ;; one connection at once.
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (with-collected-log ()
       (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server :verify :required)
          (dolist (client '(:cl+ssl :pure-tls))
            (let ((ok 0) (problems '()))
              (dotimes (i 15)
                (collected-log t)
                (let ((result (handler-case (tls-roundtrip client :cert t)
                                (error (e) (format nil "~a: ~a" (type-of e) e)))))
                  (if (equal "secure" result)
                      (incf ok)
                      (push (format nil "round trip ~d: ~a~{~%    ~a~}" i result
                                    (progn (sleep 0.5) (collected-log)))
                            problems))))
              (is (= 15 ok) "~a client -> ~a broker: ~d/15 round trips~{~%  ~a~}"
                  client server ok (reverse problems)))
            (clear-tls-session-cache)
            (let ((c (make-client :host "localhost" :port *port* :operation-timeout 10
                                  :tls (client-tls client)
                                  :client-id (format nil "busy-~(~a~)" client))))
              (connect c)
              (unwind-protect
                   (progn
                     (subscribe c "busy/#" :qos 1)
                     (let ((threads (loop for k below 4
                                          collect (let ((k k))
                                                    (bt:make-thread
                                                     (lambda ()
                                                       (dotimes (j 50)
                                                         (publish c (format nil "busy/~d" k)
                                                                  (format nil "~d" j) :qos 1)))))))
                           (received (loop repeat 200
                                           for m = (receive-message c :timeout 5)
                                           while m count m)))
                       (mapc #'bt:join-thread threads)
                       (is (= 200 received) "~a client <-> ~a broker concurrent: ~d/200"
                           client server received)))
                (disconnect c)))))))))

(defun openssl-fingerprint (file)
  "FILE's SHA-256 certificate fingerprint as octets, computed by openssl."
  (let* ((out (uiop:run-program (list "openssl" "x509" "-in" (namestring file) "-noout"
                                      "-fingerprint" "-sha256")
                                :output :string))
         (hex (remove #\: (subseq out (1+ (position #\= out)))))
         (hex (string-trim '(#\Space #\Newline #\Return) hex)))
    (coerce (loop for i below (length hex) by 2
                  collect (parse-integer hex :start i :end (+ i 2) :radix 16))
            '(simple-array (unsigned-byte 8) (*)))))

(test hooks-see-client-certificate
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (let ((expected (openssl-fingerprint (pki-file "client.crt"))))
        (dolist (server '(:cl+ssl :pure-tls))
          (let ((seen nil))
            (with-broker (b :listeners (list (list :host "127.0.0.1" :port 0
                                                   :tls (server-tls server :verify :required)))
                            :authenticate (lambda (id user pass)
                                            (declare (ignore id user pass))
                                            (setf seen (connection-peer-certificate *connection*))
                                            t))
              (let ((*port* (broker-listener-port b)))
                (dolist (client '(:cl+ssl :pure-tls))
                  (setf seen nil)
                  (is (equal "secure" (tls-roundtrip client :cert t)))
                  (is (typep seen 'peer-certificate) "~a broker, ~a client" server client)
                  (when seen
                    (is (equal '("mqtt5-client") (peer-certificate-common-names seen)))
                    (is (equalp expected (peer-certificate-fingerprint seen))
                        "~a broker: fingerprint ~a" server
                        (hex (peer-certificate-fingerprint seen))))))))))))

(test tls-write-timeout
  ;; The write timeout must also unblock a TLS send: cl+ssl's polled writes
  ;; and pure-tls's blocking ones.
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (client '(:cl+ssl :pure-tls))
        (clear-tls-session-cache)
        (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                               :element-type '(unsigned-byte 8)))
               (port (usocket:get-local-port listener))
               (server (bt:make-thread
                        (lambda ()
                          (let* ((sock (usocket:socket-accept listener
                                                              :element-type '(unsigned-byte 8)))
                                 (tr (make-tls-socket-transport sock (server-tls :pure-tls)
                                                                :server t :timeout 10)))
                            (transport-read-packet tr)
                            (transport-send-packet tr (make-instance 'connack-packet))
                            ;; Stop reading.
                            (sleep 15)
                            (transport-close tr)))
                        :name "stalled TLS server")))
          (unwind-protect
               (let ((c (make-client :host "localhost" :port port :keep-alive 0 :write-timeout 1
                                     :connect-timeout 10
                                     :tls (client-tls client :cert nil)))
                     (payload (make-array 65536 :element-type '(unsigned-byte 8))))
                 (connect c)
                 (let ((start (get-internal-real-time)))
                   (signals connection-lost (loop repeat 10000 do (publish c "t" payload))
                     "~a client" client)
                   (is (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 8)
                       "~a client took too long" client))
                 (ignore-errors (disconnect c)))
            (usocket:socket-close listener)
            (bt:destroy-thread server))))))

;;; Reloading a listener's certificate, and listeners added at run time

(defun tls-connect (backend ca &key (client-id (format nil "reload-~(~a~)" backend)))
  "A connected client trusting the CA in file CA, after a full handshake."
  (clear-tls-session-cache)
  (let ((c (make-client :host "localhost" :port *port* :connect-timeout 10
                        :client-id client-id
                        :tls (make-tls-options :backend backend :ca-file (pki-file ca)))))
    (connect c)
    c))

(defun server-common-names (client)
  "The common names of the certificate CLIENT's server presented."
  (let ((cert (transport-peer-certificate (client-transport client))))
    (and cert (peer-certificate-common-names cert))))

(defun echo-works-p (client topic)
  (subscribe client topic :qos 1)
  (publish client topic "still here" :qos 1)
  (let ((m (receive-message client :timeout 5)))
    (and m (equal "still here" (message-payload-string m)))))

(test tls-reload-certificate
  ;; A new certificate (from another CA) is used for new handshakes; a
  ;; connection made before the reload continues untouched.
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server)
          (let ((old (tls-connect :pure-tls "ca.crt" :client-id "before-reload")))
            (unwind-protect
                 (progn
                   (is (equal '("localhost") (server-common-names old)))
                   (let ((new (reload-listener-tls
                               b *port* (list :backend server
                                              :certificate (pki-file "server2.crt")
                                              :key (pki-file "server2.key")))))
                     (is (eq new (listener-tls (find-broker-listener b *port*))))
                     (is (equal (pki-file "server2.crt") (tls-options-certificate new))))
                   (dolist (client '(:cl+ssl :pure-tls))
                     (signals error (disconnect (tls-connect client "ca.crt"))
                       "~a broker, ~a client: old CA still trusted" server client)
                     (let ((c (tls-connect client "ca2.crt")))
                       (unwind-protect
                            (progn
                              (is (equal '("localhost-2") (server-common-names c))
                                  "~a broker, ~a client" server client)
                              (is (echo-works-p c "reload/new")))
                         (disconnect c))))
                   (is (connectedp old))
                   (is (echo-works-p old "reload/old")
                       "~a broker: connection from before the reload" server))
              (disconnect old)))))))

(test tls-reload-rejects-bad-certificate
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server)
          (let ((before (listener-tls (find-broker-listener b *port*))))
            (flet ((bad (&rest args)
                     (signals error (reload-listener-tls b *port* (list* :backend server args))
                       "~a: ~s accepted" server args)
                     (is (eq before (listener-tls (find-broker-listener b *port*))))))
              ;; Key of another certificate.
              (bad :certificate (pki-file "server.crt") :key (pki-file "server2.key"))
              ;; Not a certificate at all.
              (bad :certificate (pki-file "server.ext") :key (pki-file "server.key"))
              ;; Missing files.
              (bad :certificate (pki-file "missing.crt") :key (pki-file "server.key"))
              (bad :certificate (pki-file "server.crt") :key (pki-file "missing.key"))
              (bad :certificate (pki-file "server.crt") :key (pki-file "server.key")
                   :ca-file (pki-file "missing-ca.crt"))
              (bad))
            ;; A listener with unusable TLS files is not added either.
            (signals error (add-broker-listener
                            b :host "127.0.0.1" :port 0
                              :tls (list :backend server :certificate (pki-file "server.crt")
                                         :key (pki-file "server2.key"))))
            (is (= 1 (length (broker-listeners b))))
            (dolist (client '(:cl+ssl :pure-tls))
              (let ((c (tls-connect client "ca.crt")))
                (unwind-protect
                     (is (equal '("localhost") (server-common-names c))
                         "~a broker, ~a client after rejected reloads" server client)
                  (disconnect c)))))))))

(test tls-reload-in-place
  ;; A certificate renewed in place: RELOAD-LISTENER-TLS without new settings
  ;; reads the same files again.
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (let* ((dir (uiop:ensure-directory-pathname
                   (format nil "~arenew-~d/" (namestring *pki-dir*) (random 1000000))))
             (crt (merge-pathnames "live.crt" dir))
             (key (merge-pathnames "live.key" dir)))
        (ensure-directories-exist dir)
        (flet ((install (name)
                 (uiop:copy-file (pki-file (format nil "~a.crt" name)) crt)
                 (uiop:copy-file (pki-file (format nil "~a.key" name)) key)))
          (unwind-protect
               (dolist (server '(:cl+ssl :pure-tls))
                 (install "server")
                 (with-broker (b :listeners (list (list :host "127.0.0.1" :port 0
                                                        :tls (list :backend server
                                                                   :certificate crt
                                                                   :key key))))
                   (let ((*port* (broker-listener-port b)))
                     (let ((c (tls-connect :pure-tls "ca.crt")))
                       (is (equal '("localhost") (server-common-names c)))
                       (disconnect c))
                     (install "server2")
                     ;; The files are read when the settings are loaded, not
                     ;; at each handshake.
                     (let ((c (tls-connect :pure-tls "ca.crt")))
                       (is (equal '("localhost") (server-common-names c)))
                       (disconnect c))
                     (reload-listener-tls b *port*)
                     (let ((c (tls-connect :cl+ssl "ca2.crt")))
                       (is (equal '("localhost-2") (server-common-names c))
                           "~a broker after reload in place" server)
                       (disconnect c)))))
            (uiop:delete-directory-tree dir :validate t :if-does-not-exist :ignore))))))

(test tls-listener-added-at-run-time
  (if (not (ensure-pki))
      (skip "openssl is not available")
      (with-test-broker ()
        (let ((l (add-broker-listener *broker* :host "127.0.0.1" :port 0
                                               :tls (server-tls :cl+ssl))))
          (is (equal (list (broker-listener-port *broker*) (listener-port l))
                     (mapcar #'listener-port (broker-listeners *broker*))))
          (let ((*port* (listener-port l)))
            (let ((c (tls-connect :pure-tls "ca.crt")))
              (unwind-protect (is (echo-works-p c "added/tls"))
                (disconnect c))))
          ;; A plain listener has no TLS settings to reload.
          (signals mqtt-error (reload-listener-tls *broker* *port*))
          (remove-broker-listener *broker* l)))))
