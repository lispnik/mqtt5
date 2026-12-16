;;;; fuzz.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Fuzzer for the codec and a live broker. Too slow for `make test` (whose
;;;; CODEC-FUZZ test is a small fixed-seed version of the codec half), so it
;;;; runs on its own:
;;;;
;;;;   make fuzz
;;;;   FUZZ_CODEC=200000 FUZZ_BROKER=5000 FUZZ_SEED=42 make fuzz
;;;;
;;;; Codec: mutated encodings of valid packets go through READ-PACKET (with
;;;; short reads) and DECODE-PACKET-OCTETS. Each must return a packet or
;;;; signal MQTT-PROTOCOL-VIOLATION or CONNECTION-LOST; the two must agree on
;;;; exactly framed input; and whatever decodes must re-encode to a fixpoint.
;;;;
;;;; Broker: each iteration opens a raw connection and sends a fuzzed CONNECT,
;;;; or a valid CONNECT followed by valid and fuzzed packets, then a PINGREQ.
;;;; The broker must close the connection or answer, log no error that is not
;;;; an MQTT-ERROR, stay able to serve a fresh client, and keep a subscriber
;;;; to # connected throughout. The broker records its state in a memory
;;;; store, and loading the store must reproduce that state at the end.
;;;;
;;;; Exits non-zero if anything is found. Print the seed and rerun with
;;;; FUZZ_SEED to reproduce.

(require :asdf)
(asdf:load-system "mqtt5/tests")
(in-package #:mqtt5/tests)

(defun env-integer (name default)
  (let ((v (uiop:getenv name)))
    (if (and v (plusp (length v))) (parse-integer v) default)))

(defvar *codec-iterations* (env-integer "FUZZ_CODEC" 200000))
(defvar *broker-iterations* (env-integer "FUZZ_BROKER" 2000))
(defvar *seed* (env-integer "FUZZ_SEED" (random 1000000 (make-random-state t))))

(format t "~&fuzz: seed ~d, ~d codec inputs, ~d broker sessions~%"
        *seed* *codec-iterations* *broker-iterations*)
(setf *random-state* (sb-ext:seed-random-state *seed*))

;;; Corpus: one or more valid packets of every type, with properties.

(defun corpus-packets ()
  (list
   (make-instance 'connect-packet
                  :client-id "client-1" :clean-start nil :keep-alive 30
                  :username "user" :password (octets 1 2 3)
                  :will-topic "will/t" :will-payload "bye" :will-qos 2 :will-retain t
                  :will-properties '(:will-delay-interval 5 :content-type "text/plain"
                                     :user-properties (("a" . "1")))
                  :properties '(:session-expiry-interval 3600 :receive-maximum 10
                                :maximum-packet-size 1000 :topic-alias-maximum 5
                                :request-response-information 1 :request-problem-information 0
                                :authentication-method "SCRAM" :authentication-data #(9 9)
                                :user-properties (("k" . "v") ("k" . "w"))))
   (make-instance 'connect-packet :client-id "x")
   (make-instance 'connect-packet :client-id "x" :password (octets 7))
   (make-instance 'connack-packet
                  :session-present t
                  :properties '(:assigned-client-identifier "auto-1" :server-keep-alive 20
                                :maximum-qos 1 :retain-available 0 :topic-alias-maximum 10
                                :wildcard-subscription-available 0
                                :subscription-identifier-available 1
                                :shared-subscription-available 0
                                :response-information "resp/" :server-reference "other:1883"
                                :reason-string "ok"))
   (make-instance 'publish-packet
                  :topic "a/b" :qos 2 :dup t :retain t :id 513 :payload "payload"
                  :properties '(:payload-format-indicator 1 :message-expiry-interval 60
                                :content-type "text/plain" :response-topic "r/t"
                                :correlation-data #(1 2) :topic-alias 3
                                :subscription-identifiers (1 268435455)
                                :user-properties (("x" . "y"))))
   (make-instance 'publish-packet :topic "t" :payload "xyz")
   (make-instance 'publish-packet :topic "t" :qos 1 :id 1
                  :payload (make-array 300 :element-type '(unsigned-byte 8) :initial-element 65))
   (make-instance 'puback-packet :id 1)
   (make-instance 'pubrec-packet :id 65535 :reason-code #x91)
   (make-instance 'pubrel-packet :id 2 :reason-code #x92 :properties '(:reason-string "no"))
   (make-instance 'pubcomp-packet :id 3)
   (make-instance 'subscribe-packet
                  :id 10 :properties '(:subscription-identifiers (42))
                  :subscriptions (list (make-subscription "a/+" :qos 1 :no-local t)
                                       (make-subscription "b/#" :qos 2 :retain-as-published t
                                                                :retain-handling 2)
                                       (make-subscription "$share/g/c" :qos 0)))
   (make-instance 'suback-packet :id 3 :reason-codes '(0 1 2 #x80))
   (make-instance 'unsubscribe-packet :id 4 :filters '("a" "b/#"))
   (make-instance 'unsuback-packet :id 4 :reason-codes '(0 #x11))
   (make-instance 'pingreq-packet)
   (make-instance 'pingresp-packet)
   (make-instance 'disconnect-packet :reason-code #x8E
                                     :properties '(:session-expiry-interval 0 :server-reference "x"))
   (make-instance 'disconnect-packet)
   (make-instance 'auth-packet :reason-code #x18
                               :properties '(:authentication-method "M" :authentication-data #(1)))
   ;; Deeper than the broker's default MAX-TOPIC-LEVELS (128).
   (make-instance 'subscribe-packet :id 11 :subscriptions (list (make-subscription (deep-topic 200))))
   (make-instance 'publish-packet :topic (deep-topic 200) :qos 1 :id 5 :payload "deep")))

(defvar *corpus* (mapcar #'encode-packet (corpus-packets)))

;;; Mutations

(defun interesting-byte ()
  (case (random 6)
    (0 0) (1 #xFF) (2 #x7F) (3 #x80)
    (4 (random 64))                     ; property identifiers, small lengths
    (t (random 256))))

(defun to-octets (list)
  (coerce list '(simple-array (unsigned-byte 8) (*))))

(defun mutate-once (v)
  (let* ((l (coerce v 'list))
         (n (length l)))
    (flet ((pos () (random n)))
      (to-octets
       (if (zerop n)
           (list (interesting-byte))
           (case (random 11)
             (0 (let ((i (pos))) (setf (nth i l) (logxor (nth i l) (ash 1 (random 8)))) l))
             (1 (let ((i (pos))) (setf (nth i l) (interesting-byte)) l))
             (2 (let ((i (random (1+ n))))
                  (append (subseq l 0 i) (list (interesting-byte)) (subseq l i))))
             (3 (let ((i (pos))) (append (subseq l 0 i) (subseq l (1+ i)))))
             (4 (subseq l 0 (random (1+ n))))                          ; truncate
             (5 (setf (first l) (logior (logand (first l) #xF0) (random 16))) l) ; flags
             (6 (setf (first l) (logior (ash (random 16) 4) (logand (first l) #x0F))) l) ; type
             (7 (let ((i (random (1+ n))) (k (1+ (random 8))))       ; duplicate a slice
                  (append (subseq l 0 i) (subseq l i (min n (+ i k))) (subseq l i))))
             (8 (let ((o (coerce (nth (random (length *corpus*)) *corpus*) 'list))) ; splice
                  (append (subseq l 0 (random (1+ n))) (subseq o (random (1+ (length o)))))))
             (9 (let ((i (random (1+ n))))                           ; insert a 2-byte length
                  (append (subseq l 0 i) (list (random 256) (random 256)) (subseq l i))))
             (t (let ((i (pos))) (setf (nth i l) (mod (1+ (nth i l)) 256)) l))))))))

(defun fix-remaining-length (v)
  "Rewrite the fixed header so the remaining length matches the body, so
mutations reach the body decoders instead of stopping at the framing."
  (if (< (length v) 2)
      v
      (let ((i 1))
        (loop while (and (< i (length v)) (< i 5) (logbitp 7 (aref v i))) do (incf i))
        (let ((body (subseq v (min (length v) (1+ i))))
              (buf (make-obuf)))
          (put-varint buf (length body))
          (concatenate '(simple-array (unsigned-byte 8) (*))
                       (vector (aref v 0)) (obuf-octets buf) body)))))

(defun random-input ()
  (let ((v (copy-seq (nth (random (length *corpus*)) *corpus*))))
    (dotimes (_ (1+ (random 4)))
      (setf v (mutate-once v)))
    (if (< (random 10) 8) (fix-remaining-length v) v)))

;;; Codec

(defvar *codec-findings* (make-hash-table :test 'equal)
  "Distinct findings, keyed by kind and condition, to the first input.")

(defun note (kind input what)
  (let* ((text (if (typep what 'condition)
                   (format nil "~a: ~a" (type-of what) what)
                   (princ-to-string what)))
         (key (list kind (subseq text 0 (min 120 (length text))))))
    (unless (gethash key *codec-findings*)
      (setf (gethash key *codec-findings*) (hex input))
      (format t "~&FINDING ~a~%  ~a~%  input ~a~%" kind text (hex input)))))

(defmacro guarded ((kind input) &body body)
  "BODY's value, or :VIOLATION or :LOST for the conditions decoding may
signal. Anything else, or taking over five seconds, is noted as a finding."
  `(handler-case
       (sb-ext:with-timeout 5
         (handler-case (progn ,@body)
           (mqtt-protocol-violation () :violation)
           (connection-lost () :lost)))
     (sb-ext:timeout () (note ,kind ,input "timed out") :bad)
     (storage-condition (c) (note ,kind ,input c) :bad)
     (error (c) (note ,kind ,input c) :bad)))

(defun check-codec (input)
  (let* ((chunk (1+ (random (max 1 (length input)))))
         (streamed (guarded (:read-packet input)
                     (read-packet (make-short-read-stream input chunk))))
         (decoded (guarded (:decode-packet-octets input) (decode-packet-octets input))))
    ;; On exactly framed input the stream reader and the octet decoder must
    ;; agree. (With trailing bytes they rightly differ: the stream reader
    ;; stops at the packet boundary.)
    (when (and (equalp input (fix-remaining-length input))
               (not (eq (typep streamed 'mqtt5:packet) (typep decoded 'mqtt5:packet))))
      (note :disagree input (format nil "read-packet gave ~a, decode-packet-octets gave ~a"
                                    streamed decoded)))
    ;; Whatever decodes must re-encode, and re-encoding must be a fixpoint.
    (when (typep decoded 'mqtt5:packet)
      (let ((wire (guarded (:re-encode input) (encode-packet decoded))))
        (when (typep wire '(vector (unsigned-byte 8)))
          (let ((again (guarded (:re-decode input) (decode-packet-octets wire))))
            (cond ((not (typep again 'mqtt5:packet))
                   (note :re-decode input again))
                  ((not (equalp wire (guarded (:re-encode input) (encode-packet again))))
                   (note :not-a-fixpoint input (type-of again))))))))))

(defun run-codec ()
  (let ((start (get-internal-real-time)))
    (dotimes (i *codec-iterations*)
      (check-codec (random-input))
      (when (zerop (mod (1+ i) 50000))
        (format t "~&codec: ~d (~,1fs)~%" (1+ i)
                (/ (- (get-internal-real-time) start) internal-time-units-per-second))))
    ;; Hostile framing for every packet type: the largest remaining length, an
    ;; over-long one, and non-minimal encodings.
    (dotimes (type 16)
      (dolist (len '((#xFF #xFF #xFF #x7F) (#xFF #xFF #xFF #xFF #x01) (#x80 #x80 #x80 #x80 #x00)
                     (#x80 #x00) (#xFF #x7F)))
        (check-codec (to-octets (cons (ash type 4) len)))))
    (format t "~&codec: ~d distinct finding(s)~%" (hash-table-count *codec-findings*))
    (hash-table-count *codec-findings*)))

;;; Broker

(defvar *broker-errors* '()
  "Errors the broker logged that are neither MQTT-ERRORs nor I/O errors (a
peer resetting its connection): the broker hit a Lisp error.")
(defvar *broker-errors-lock* (bt:make-lock "fuzz log"))

(defun record-broker-errors (level control &rest args)
  (declare (ignore level))
  (dolist (a args)
    (when (and (typep a 'error)
               (not (typep a '(or mqtt-error stream-error usocket:socket-error))))
      (bt:with-lock-held (*broker-errors-lock*)
        (push (format nil "~a: ~a (~a)" (type-of a) a (apply #'format nil control args))
              *broker-errors*)))))

(defun broker-healthy-p ()
  "Can a fresh client still connect, subscribe and get its own message back?"
  (handler-case
      (sb-ext:with-timeout 10
        (with-test-client (c :client-id "health")
          (subscribe c "health/#" :qos 1)
          (publish c "health/x" "ok" :qos 1)
          (= 1 (length (receive-all c :timeout 2 :max 1)))))
    (error (e) (format t "~&broker: health check failed: ~a~%" e) nil)
    (sb-ext:timeout () (format t "~&broker: health check timed out~%") nil)))

(defun framing (octets)
  "Walk OCTETS as MQTT frames: :COMPLETE if they end on a frame boundary,
:MALFORMED if a remaining length runs past four bytes, else :PARTIAL."
  (let ((i 0) (n (length octets)))
    (loop
      (when (= i n) (return :complete))
      (incf i)
      (let ((len 0) (multiplier 1) (k 0))
        (loop
          (when (>= i n) (return-from framing :partial))
          (let ((b (aref octets i)))
            (incf i)
            (incf k)
            (when (and (= k 4) (logbitp 7 b)) (return-from framing :malformed))
            (incf len (* multiplier (logand b #x7F)))
            (setf multiplier (* multiplier 128))
            (unless (logbitp 7 b) (return))))
        (when (> (+ i len) n) (return :partial))
        (incf i len)))))

(defun read-reply (stream)
  (handler-case (read-packet stream)
    (sb-sys:io-timeout () :timeout)
    (error () :closed)))

(defun fuzz-session (session-packets)
  "One raw connection. Returns :OK, or the fuzzed octets sent if the broker
neither closed the connection nor answered although they were complete frames."
  (let ((sent '()))
    (handler-case
        ;; usocket's :TIMEOUT is also a read timeout: a second without a
        ;; reply counts as no reply.
        (let* ((sock (usocket:socket-connect "127.0.0.1" *port* :element-type '(unsigned-byte 8)
                                                                :timeout 1))
               (s (usocket:socket-stream sock)))
          (unwind-protect
               (flet ((send (v) (push v sent) (raw-send s v))
                      (await (&rest types)
                        (raw-send s (encode-packet (make-instance 'pingreq-packet)))
                        (loop for p = (read-reply s)
                              until (or (symbolp p) (some (lambda (type) (typep p type)) types))
                              finally (return p))))
                 (let ((reply
                         (if (< (random 10) 2)
                             (progn
                               (send (fix-remaining-length
                                      (mutate-once (mutate-once (nth (random 3) *corpus*)))))
                               (await 'connack-packet 'pingresp-packet))
                             (progn
                               (raw-send s (encode-packet
                                            (make-instance 'connect-packet
                                                           :client-id (format nil "fz~d" (random 20))
                                                           :clean-start (zerop (random 2)))))
                               (dotimes (_ (1+ (random 6)))
                                 (send (if (zerop (random 3))
                                           (nth (random (length session-packets)) session-packets)
                                           (random-input))))
                               (await 'pingresp-packet 'disconnect-packet)))))
                   ;; No reply is right when the fuzzed bytes end inside a frame:
                   ;; the broker is waiting for the rest, and our PINGREQ became
                   ;; part of that frame.
                   (if (and (eq reply :timeout)
                            (not (eq :partial (framing (apply #'concatenate
                                                              '(vector (unsigned-byte 8))
                                                              (reverse sent))))))
                       (reverse sent)
                       :ok)))
            (ignore-errors (usocket:socket-close sock))))
      (error () :ok))))

(defun run-broker ()
  ;; Set globally: the broker logs from its own threads, which do not see a
  ;; LET binding made here.
  (let ((saved-log-function *log-function*))
    (setf *log-function* #'record-broker-errors)
    (unwind-protect (run-broker-sessions)
      (setf *log-function* saved-log-function))))

(defun run-broker-sessions ()
  (let ((hangs '())
        (watcher-lost nil)
        (healthy t)
        (store (make-memory-store))
        (store-mismatch nil))
    (with-test-broker (:store store)
      ;; Sees whatever the fuzzed publishers get through, so the broker's
      ;; re-encoding of fuzzed input is exercised too.
      (with-test-client (watcher :client-id "watcher"
                                 :on-disconnect (lambda (c reason)
                                                  (declare (ignore c))
                                                  (when reason (setf watcher-lost reason))))
        (subscribe watcher "#" :qos 2)
        (let ((session-packets (remove-if (lambda (v) (= (ash (aref v 0) -4) 1)) *corpus*)))
          (dotimes (i *broker-iterations*)
            (let ((result (fuzz-session session-packets)))
              (unless (eq result :ok)
                (push result hangs)
                (format t "~&FINDING broker neither closed nor answered after:~{~%    ~a~}~%"
                        (mapcar #'hex result))))
            (when (zerop (mod (1+ i) 500))
              (let ((ok (broker-healthy-p)))
                (unless ok (setf healthy nil))
                (format t "~&broker: ~d sessions, ~d connection(s) open, healthy ~a~%"
                        (1+ i) (hash-table-count (broker-connections *broker*)) ok)))))
        (receive-all watcher :timeout 1 :max 100000)
        (unless (broker-healthy-p) (setf healthy nil))
        (unless (connectedp watcher)
          (setf watcher-lost (or watcher-lost t)))
        (multiple-value-bind (live records refs)
            (with-broker-lock (*broker*)
              (values (dump-state *broker*) (mqtt5::memory-store-records store)
                      (reference-errors *broker*)))
          (let ((fresh (make-broker)))
            (with-broker-lock (fresh)
              (load-broker-state fresh records)
              (unless (and (null refs) (equal live (dump-state fresh)))
                (setf store-mismatch (list :refs refs))))))))
    (let ((seen (make-hash-table :test 'equal)))
      (dolist (e *broker-errors*)
        (let ((key (subseq e 0 (min 100 (length e)))))
          (unless (gethash key seen)
            (setf (gethash key seen) t)
            (format t "~&FINDING broker error: ~a~%" e)))))
    (when watcher-lost
      (format t "~&FINDING the subscriber to # was disconnected: ~a~%" watcher-lost))
    (unless healthy
      (format t "~&FINDING the broker failed a health check~%"))
    (when store-mismatch
      (format t "~&FINDING the store does not reproduce the broker's state: ~s~%"
              store-mismatch))
    (format t "~&broker: ~d error(s), ~d hang(s), healthy ~a, subscriber connected ~a~%"
            (length *broker-errors*) (length hangs) healthy (not watcher-lost))
    (+ (length *broker-errors*) (length hangs) (if healthy 0 1) (if watcher-lost 1 0)
       (if store-mismatch 1 0))))

(let ((findings (+ (run-codec) (run-broker))))
  (format t "~&fuzz: ~:[no findings~;~:*~d finding(s); reproduce with FUZZ_SEED=~d~]~%"
          (and (plusp findings) findings) *seed*)
  (uiop:quit (if (zerop findings) 0 1)))
