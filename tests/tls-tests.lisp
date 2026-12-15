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
      (dolist (server '(:cl+ssl :pure-tls))
        (with-tls-broker (server :verify :required)
          (dolist (client '(:cl+ssl :pure-tls))
            (let ((ok 0))
              (dotimes (i 15)
                (when (equal "secure" (ignore-errors (tls-roundtrip client :cert t)))
                  (incf ok)))
              (is (= 15 ok) "~a client -> ~a broker: ~d/15 round trips" client server ok))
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
                (disconnect c))))))))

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
