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
  "A client's certificate chain and private key, parsed once per options
object. A listener's are in its options' server state."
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

(defstruct (server-state (:constructor make-server-state (context chain key trust-store)))
  "What a listener's handshakes need, loaded once per options object."
  context chain key trust-store)

(defun check-key-matches (chain key options)
  "Signal an error unless KEY signs what the leaf certificate's public key
verifies. VERIFY-CERTIFICATE-VERIFY-SIGNATURE signals when a signature does
not verify."
  (let ((algorithm (first (pure-tls::signature-algorithms-for-private-key key)))
        (content (make-array 64 :element-type '(unsigned-byte 8) :initial-element 42)))
    (unless (and algorithm
                 (handler-case
                     (progn
                       (pure-tls::verify-certificate-verify-signature
                        (first chain) algorithm
                        (pure-tls::sign-data-with-algorithm content key algorithm)
                        content)
                       t)
                   (error () nil)))
      (error 'mqtt5:mqtt-error
             :message (format nil "TLS key ~a does not match certificate ~a"
                              (tls-options-key options) (tls-options-certificate options))))))

(defun load-server-credentials (options)
  (let* ((cert-file (namestring (tls-options-certificate options)))
         (chain (handler-bind ((warning #'muffle-warning))
                  (pure-tls:load-certificate-chain cert-file)))
         (key (pure-tls:load-private-key (namestring (tls-options-key options)))))
    (unless chain
      (error 'mqtt5:mqtt-error
             :message (format nil "no usable certificate in ~a" cert-file)))
    (check-key-matches chain key options)
    (values chain key)))

(defmethod mqtt5::tls-backend-prepare-server ((backend pure-tls-backend) options)
  (unless (and (tls-options-certificate options) (tls-options-key options))
    (error 'mqtt5:mqtt-error :message "a TLS listener needs :certificate and :key"))
  (let ((mode (mqtt5::server-verify-mode options)))
    (multiple-value-bind (chain key) (load-server-credentials options)
      (let ((ctx (build-context options mode)))
        (make-server-state
         ctx chain key
         ;; pure-tls verifies client certificate chains only against an
         ;; explicit trust store; without one it would accept a certificate
         ;; from any issuer.
         (when mode
           (or (pure-tls::tls-context-trust-store ctx)
               (pure-tls::load-system-trust-store)
               (error 'mqtt5:mqtt-error
                      :message "no CA certificates to verify client certificates"))))))))

(defmethod mqtt5::tls-backend-server-stream ((backend pure-tls-backend) socket options)
  (let ((mode (mqtt5::server-verify-mode options))
        (state (mqtt5::server-tls-state options)))
    (values
     ;; On macOS pure-tls hands chain verification to Security.framework,
     ;; which it always asks to evaluate the chain as a TLS *server*
     ;; certificate. A client certificate limited to clientAuth then fails
     ;; with "not permitted for this usage". Client certificates are always
     ;; checked against an explicit trust store here, so use pure-tls's own
     ;; verifier, which checks the chain for the client-auth purpose.
     (apply #'call-with-lisp-verification
            #'pure-tls:make-tls-server-stream (usocket:socket-stream socket)
            :context (server-state-context state)
            :certificate (server-state-chain state)
            :key (server-state-key state)
            :verify (verify-constant mode)
            (append
             (when mode
               (list :trust-store (server-state-trust-store state)))
             (when (tls-options-alpn-protocols options)
               (list :alpn-protocols (tls-options-alpn-protocols options)))))
     :full-duplex)))

(defun call-with-lisp-verification (function &rest args)
  (let ((pure-tls:*use-macos-keychain* nil))
    (apply function args)))

(defmethod mqtt5::tls-backend-peer-certificate ((backend pure-tls-backend) stream)
  (let ((cert (pure-tls:tls-peer-certificate stream)))
    (when cert
      (mqtt5::make-peer-certificate
       (pure-tls:certificate-subject-common-names cert)
       (coerce (pure-tls:certificate-fingerprint cert :sha256) 'mqtt5::octets)))))

(mqtt5:register-tls-backend :pure-tls (make-instance 'pure-tls-backend))
