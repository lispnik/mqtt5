;;;; tls.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; TLS with client certificates (mutual TLS), using both backends: the
;;;; broker listens with cl+ssl and the client connects with pure-tls. The
;;;; backend is chosen per listener and per client with :BACKEND.
;;;;
;;;; Needs the openssl command to create a throwaway CA and certificates.
;;;;
;;;; Run from the repository root:
;;;;   sbcl --non-interactive --load examples/tls.lisp

(asdf:load-system "mqtt5/cl+ssl")
(asdf:load-system "mqtt5/pure-tls")

(defpackage #:mqtt5/examples/tls
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/examples/tls)

(defun make-pki ()
  "Create a CA, a server certificate for localhost and a client certificate in
a new temporary directory. Returns the directory."
  (let ((dir (uiop:ensure-directory-pathname
              (format nil "~a/mqtt5-example-pki-~d/"
                      (string-right-trim "/" (namestring (uiop:temporary-directory)))
                      (random 1000000000 (make-random-state t))))))
    (ensure-directories-exist dir)
    (uiop:run-program
     (list "sh" "-c" (format nil "set -e; cd '~a'
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 30 -subj '/CN=example CA' -out ca.crt \\
  -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl ecparam -name prime256v1 -genkey -noout -out server.key
openssl req -new -key server.key -subj '/CN=localhost' -out server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\\nextendedKeyUsage=serverAuth\\nbasicConstraints=CA:FALSE\\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 \\
  -sha256 -extfile server.ext -out server.crt
openssl ecparam -name prime256v1 -genkey -noout -out client.key
openssl req -new -key client.key -subj '/CN=example client' -out client.csr
printf 'extendedKeyUsage=clientAuth\\nbasicConstraints=CA:FALSE\\n' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 \\
  -sha256 -extfile client.ext -out client.crt"
                             (namestring dir)))
     :output nil :error-output nil)
    dir))

(defun run ()
  (let ((dir (make-pki)))
    (flet ((file (name) (namestring (merge-pathnames name dir))))
      (unwind-protect
           (mqtt5:with-broker
               (broker :listeners
                       (list (list :host "127.0.0.1" :port 0
                                   :tls (mqtt5:make-tls-options
                                         :backend :cl+ssl
                                         :certificate (file "server.crt")
                                         :key (file "server.key")
                                         ;; Demand a client certificate
                                         ;; signed by this CA.
                                         :ca-file (file "ca.crt")
                                         :verify :required))))
             (let ((port (mqtt5:broker-listener-port broker)))
               (format t "TLS backends loaded: ~a~%" (mqtt5:available-tls-backends))

               ;; The client verifies the server certificate and host name
               ;; against the CA, and presents its own certificate.
               (mqtt5:with-client
                   (c :host "localhost" :port port :client-id "tls-demo"
                      :tls (mqtt5:make-tls-options
                            :backend :pure-tls
                            :ca-file (file "ca.crt")
                            :certificate (file "client.crt")
                            :key (file "client.key")))
                 (mqtt5:subscribe c "secure/#" :qos 1)
                 (mqtt5:publish c "secure/greeting" "hello over TLS" :qos 1)
                 (let ((m (mqtt5:receive-message c :timeout 5)))
                   (format t "~a: ~a~%"
                           (mqtt5:message-topic m) (mqtt5:message-payload-string m))))

               ;; Without a client certificate the broker ends the handshake.
               ;; This client uses cl+ssl: pure-tls caches TLS 1.3 session
               ;; tickets per host name, so a second pure-tls client could
               ;; resume the session the first one authenticated.
               (handler-case
                   (mqtt5:with-client
                       (c :host "localhost" :port port :client-id "no-cert"
                          :connect-timeout 5
                          :tls (mqtt5:make-tls-options :backend :cl+ssl
                                                       :ca-file (file "ca.crt")))
                     (declare (ignorable c))
                     (format t "unexpected: connected without a certificate~%"))
                 (error (e)
                   (format t "no client certificate: refused (~a)~%" (type-of e))))))
        (uiop:delete-directory-tree dir :validate t :if-does-not-exist :ignore)))))

(run)
