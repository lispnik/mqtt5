;;;; pure-tls.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; TLS backend using pure-tls, a pure Common Lisp TLS 1.3 implementation.
;;;;
;;;; pure-tls keeps separate read and write record state over an ordinary Lisp
;;;; socket stream, so the transport runs full duplex: one thread blocks
;;;; reading while others write under the transport lock. pure-tls speaks
;;;; TLS 1.3 only; the peer must support it.

(defpackage #:mqtt5.pure-tls
  (:use #:cl)
  (:import-from #:mqtt5
                #:tls-options-ca-file #:tls-options-ca-directory
                #:tls-options-certificate #:tls-options-key
                #:tls-options-alpn-protocols)
  (:export #:pure-tls-backend))

(in-package #:mqtt5.pure-tls)

(defclass pure-tls-backend ()
  ((cache :initform (make-hash-table :test 'equal) :reader backend-cache)
   (lock :initform (bt:make-lock "mqtt5 pure-tls") :reader backend-lock)))

(defun namestring-or-nil (x)
  (and x (namestring x)))

(defun verify-constant (mode)
  (ecase mode
    ((nil) pure-tls:+verify-none+)
    (:optional pure-tls:+verify-peer+)
    (:required pure-tls:+verify-required+)))

(defun build-context (options mode)
  (apply #'pure-tls:make-tls-context
         :verify-mode (verify-constant mode)
         (append
          (when (tls-options-ca-file options)
            (list :ca-file (namestring (tls-options-ca-file options))))
          (when (tls-options-ca-directory options)
            (list :ca-directory (namestring (tls-options-ca-directory options))))
          (unless mode
            (list :auto-load-system-ca nil)))))

(defun cached (backend key thunk)
  (bt:with-lock-held ((backend-lock backend))
    (multiple-value-bind (v found) (gethash key (backend-cache backend))
      (if found
          v
          (setf (gethash key (backend-cache backend)) (funcall thunk))))))

(defun credentials (backend options)
  "Certificate chain and private key, parsed once per options object."
  (when (tls-options-certificate options)
    (values-list
     (cached backend (list options :credentials)
             (lambda ()
               (list (pure-tls:load-certificate-chain
                      (namestring (tls-options-certificate options)))
                     (pure-tls:load-private-key
                      (namestring (tls-options-key options)))))))))

(defmethod mqtt5::tls-backend-client-stream ((backend pure-tls-backend) socket options hostname)
  (let* ((mode (mqtt5::client-verify-mode options))
         (ctx (cached backend (list options :client)
                      (lambda () (build-context options mode)))))
    (multiple-value-bind (chain key) (credentials backend options)
      (values
       (apply #'pure-tls:make-tls-client-stream (usocket:socket-stream socket)
              :hostname hostname
              :context ctx
              :verify (verify-constant mode)
              (append
               (when chain (list :client-certificate chain :client-key key))
               (when (tls-options-alpn-protocols options)
                 (list :alpn-protocols (tls-options-alpn-protocols options)))))
       :full-duplex))))

(defmethod mqtt5::tls-backend-server-stream ((backend pure-tls-backend) socket options)
  (let* ((mode (mqtt5::server-verify-mode options))
         (ctx (cached backend (list options :server)
                      (lambda () (build-context options mode)))))
    (multiple-value-bind (chain key) (credentials backend options)
      (unless chain
        (error 'mqtt5:mqtt-error :message "a TLS listener needs :certificate and :key"))
      (values
       ;; On macOS pure-tls hands chain verification to Security.framework,
       ;; which it always asks to evaluate the chain as a TLS *server*
       ;; certificate. A client certificate limited to clientAuth then fails
       ;; with "not permitted for this usage". Client certificates are always
       ;; checked against an explicit trust store here, so use pure-tls's own
       ;; verifier, which checks the chain for the client-auth purpose.
       (apply #'call-with-lisp-verification
              #'pure-tls:make-tls-server-stream (usocket:socket-stream socket)
              :context ctx
              :certificate chain
              :key key
              :verify (verify-constant mode)
              (append
               ;; pure-tls verifies client certificate chains only against an
               ;; explicit trust store; without one it would accept a
               ;; certificate from any issuer.
               (when mode
                 (list :trust-store (client-trust-store backend options ctx)))
               (when (tls-options-alpn-protocols options)
                 (list :alpn-protocols (tls-options-alpn-protocols options)))))
       :full-duplex))))

(defun call-with-lisp-verification (function &rest args)
  (let ((pure-tls:*use-macos-keychain* nil))
    (apply function args)))

(defun client-trust-store (backend options ctx)
  (cached backend (list options :client-trust-store)
          (lambda ()
            (or (pure-tls::tls-context-trust-store ctx)
                (pure-tls::load-system-trust-store)
                (error 'mqtt5:mqtt-error
                       :message "no CA certificates to verify client certificates")))))

(defmethod mqtt5::tls-backend-peer-certificate ((backend pure-tls-backend) stream)
  (let ((cert (pure-tls:tls-peer-certificate stream)))
    (when cert
      (mqtt5::make-peer-certificate
       (pure-tls:certificate-subject-common-names cert)
       (coerce (pure-tls:certificate-fingerprint cert :sha256) 'mqtt5::octets)))))

(mqtt5:register-tls-backend :pure-tls (make-instance 'pure-tls-backend))
