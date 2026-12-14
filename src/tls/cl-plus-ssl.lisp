;;;; cl-plus-ssl.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; TLS backend using cl+ssl (OpenSSL).
;;;;
;;;; OpenSSL forbids using one SSL object from two threads at once, so on SBCL
;;;; the socket is put in non-blocking mode and the transport runs in :POLLED
;;;; mode: cl+ssl's LISTEN becomes a non-blocking SSL_read and every read and
;;;; write happens under the transport lock. cl+ssl waits for readiness itself
;;;; (sb-sys:wait-until-fd-usable) when an operation would block.

(defpackage #:mqtt5.cl+ssl
  (:use #:cl)
  (:import-from #:mqtt5
                #:tls-options-verify #:tls-options-ca-file #:tls-options-ca-directory
                #:tls-options-certificate #:tls-options-key #:tls-options-key-password
                #:tls-options-alpn-protocols)
  (:export #:cl+ssl-backend))

(in-package #:mqtt5.cl+ssl)

(defclass cl+ssl-backend ()
  ((contexts :initform (make-hash-table :test 'equal) :reader backend-contexts)
   (lock :initform (bt:make-lock "mqtt5 cl+ssl") :reader backend-lock)))

(defun namestring-or-nil (x)
  (and x (namestring x)))

(defun verify-location (options)
  (let ((file (namestring-or-nil (tls-options-ca-file options)))
        (dir (namestring-or-nil (tls-options-ca-directory options))))
    (cond ((and file dir) (list file dir))
          (file file)
          (dir dir)
          (t :default))))

(defun build-context (options server)
  (let ((mode (if server
                  (ecase (mqtt5::server-verify-mode options)
                    ((nil) cl+ssl:+ssl-verify-none+)
                    (:optional cl+ssl:+ssl-verify-peer+)
                    (:required (logior cl+ssl:+ssl-verify-peer+
                                       cl+ssl:+ssl-verify-fail-if-no-peer-cert+)))
                  ;; Client verification is done by MAKE-SSL-CLIENT-STREAM's
                  ;; :VERIFY argument, which expects SSL_VERIFY_NONE here.
                  cl+ssl:+ssl-verify-none+)))
    (apply #'cl+ssl:make-context
           :verify-mode mode
           :verify-location (if (or server (mqtt5::client-verify-mode options))
                                (verify-location options)
                                nil)
           (append
            (when (and server (tls-options-certificate options))
              (list :certificate-chain-file (namestring (tls-options-certificate options))
                    :private-key-file (namestring (tls-options-key options))))
            (when (and server (tls-options-key-password options))
              (list :private-key-password (tls-options-key-password options)))))))

(defun context-for (backend options server)
  "SSL_CTX objects are cached per TLS-OPTIONS object; certificates and CA files
are loaded once."
  (bt:with-lock-held ((backend-lock backend))
    ;; EQUAL compares structure instances by identity, so this keys on the
    ;; options object itself.
    (let ((key (cons options (and server t))))
      (or (gethash key (backend-contexts backend))
          (setf (gethash key (backend-contexts backend)) (build-context options server))))))

(defun socket-target (socket)
  "Return what to hand to cl+ssl and the IO mode that goes with it."
  #+sbcl
  (let ((sb-socket (usocket:socket socket)))
    (setf (sb-bsd-sockets:non-blocking-mode sb-socket) t)
    (values (sb-bsd-sockets:socket-file-descriptor sb-socket) :polled))
  #-sbcl
  (values (usocket:socket-stream socket) :full-duplex))

(defmethod mqtt5::tls-backend-client-stream ((backend cl+ssl-backend) socket options hostname)
  (multiple-value-bind (target mode) (socket-target socket)
    (let ((ctx (context-for backend options nil))
          (verify (mqtt5::client-verify-mode options)))
      (values
       (cl+ssl:with-global-context (ctx)
         (apply #'cl+ssl:make-ssl-client-stream target
                :hostname hostname
                :verify verify
                (append
                 (when (tls-options-certificate options)
                   (list :certificate (namestring (tls-options-certificate options))
                         :key (namestring (tls-options-key options))))
                 (when (tls-options-key-password options)
                   (list :password (tls-options-key-password options)))
                 (when (tls-options-alpn-protocols options)
                   (list :alpn-protocols (tls-options-alpn-protocols options))))))
       mode))))

(defmethod mqtt5::tls-backend-server-stream ((backend cl+ssl-backend) socket options)
  (multiple-value-bind (target mode) (socket-target socket)
    (let ((ctx (context-for backend options t)))
      (values
       (cl+ssl:with-global-context (ctx)
         (cl+ssl:make-ssl-server-stream target))
       mode))))

(defmethod mqtt5::tls-backend-peer-certificate ((backend cl+ssl-backend) stream)
  ;; SSL_get1_peer_certificate: we own a reference and must free it.
  (let ((cert (cl+ssl:ssl-stream-x509-certificate stream)))
    (unless (or (null cert) (cffi:null-pointer-p cert))
      (unwind-protect
           (mqtt5::make-peer-certificate
            (cl+ssl:certificate-subject-common-names cert)
            (coerce (cl+ssl:certificate-fingerprint cert :sha256) 'mqtt5::octets))
        (cl+ssl:x509-free cert)))))

(mqtt5:register-tls-backend :cl+ssl (make-instance 'cl+ssl-backend))
