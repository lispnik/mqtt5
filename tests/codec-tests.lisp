;;;; codec-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5/tests)

(def-suite codec :in mqtt5 :description "Encoding and decoding")
(in-suite codec)

;;; Variable byte integers (1.5.5)

(test varint-boundaries
  (loop for (value size) in '((0 1) (127 1) (128 2) (16383 2) (16384 3)
                              (2097151 3) (2097152 4) (268435455 4))
        do (let* ((buf (make-obuf))
                  (octets (progn (put-varint buf value) (obuf-octets buf))))
             (is (= size (length octets)) "~d encodes in ~d bytes" value size)
             (is (= size (varint-size value)))
             (is (= value (get-varint (make-ibuf octets)))))))

(test varint-spec-examples
  (let ((buf (make-obuf)))
    (put-varint buf 321)
    (is (equalp (octets #xC1 #x02) (obuf-octets buf)))))

(test varint-out-of-range
  (signals mqtt-error (put-varint (make-obuf) 268435456))
  (signals mqtt-error (put-varint (make-obuf) -1))
  (signals-reason (#x81) (get-varint (make-ibuf (octets #xFF #xFF #xFF #xFF #x01)))))

;;; UTF-8 (1.5.4)

(test utf8-roundtrip
  (let ((s (coerce (list #\a (code-char #xE9) (code-char #x20AC) (code-char #x1F600)) 'string)))
    (is (equalp (octets #x61 #xC3 #xA9 #xE2 #x82 #xAC #xF0 #x9F #x98 #x80) (utf8-encode s)))
    (is (string= s (utf8-decode (utf8-encode s))))))

(test utf8-rejects-ill-formed
  (dolist (bad (list (octets #xC0 #x80)             ; overlong NUL
                     (octets #xE0 #x80 #x80)        ; overlong
                     (octets #xED #xA0 #x80)        ; surrogate U+D800
                     (octets #xF4 #x90 #x80 #x80)   ; above U+10FFFF
                     (octets #xF5 #x80 #x80 #x80)   ; invalid lead
                     (octets #x80)                  ; stray continuation
                     (octets #xE2 #x82)))           ; truncated
    (signals malformed-packet (utf8-decode bad))))

(test utf8-nul
  (signals malformed-packet (utf8-decode (octets #x61 #x00) :allow-nul nil))
  (is (string= (coerce (list #\a (code-char 0)) 'string) (utf8-decode (octets #x61 #x00))))
  (signals mqtt-error (encode-packet (make-instance 'publish-packet
                                                    :topic (coerce (list #\a (code-char 0)) 'string)))))

;;; Fixed encodings

(test fixed-encodings
  (is (equalp (octets #xC0 #x00) (encode-packet (make-instance 'pingreq-packet))))
  (is (equalp (octets #xD0 #x00) (encode-packet (make-instance 'pingresp-packet))))
  (is (equalp (octets #xE0 #x00) (encode-packet (make-instance 'disconnect-packet))))
  (is (equalp (octets #xF0 #x00) (encode-packet (make-instance 'auth-packet))))
  ;; Acks with success and no properties omit the reason code (3.4.2.1).
  (is (equalp (octets #x40 #x02 #x00 #x07) (encode-packet (make-instance 'puback-packet :id 7))))
  (is (equalp (octets #x62 #x02 #x00 #x07) (encode-packet (make-instance 'pubrel-packet :id 7))))
  (is (equalp (octets #x40 #x03 #x00 #x07 #x10)
              (encode-packet (make-instance 'puback-packet :id 7 :reason-code #x10))))
  (is (equalp (octets #xE0 #x01 #x04)
              (encode-packet (make-instance 'disconnect-packet :reason-code 4)))))

(test minimal-connect
  ;; CONNECT, MQTT, level 5, clean start, keep alive 60, no properties, id "a"
  (is (equalp (octets #x10 #x0E #x00 #x04 #x4D #x51 #x54 #x54 #x05 #x02 #x00 #x3C #x00
                      #x00 #x01 #x61)
              (encode-packet (make-instance 'connect-packet :client-id "a")))))

;;; Round trips

(defun same-encoding-p (packet)
  (multiple-value-bind (decoded wire again) (roundtrip packet)
    (declare (ignore decoded))
    (equalp wire again)))

(test roundtrip-connect
  (let ((p (make-instance 'connect-packet
                          :client-id "client-1" :clean-start nil :keep-alive 30
                          :username "user" :password (octets 1 2 3)
                          :will-topic "will/t" :will-payload "bye" :will-qos 2 :will-retain t
                          :will-properties '(:will-delay-interval 5 :content-type "text/plain"
                                             :user-properties (("a" . "1")))
                          :properties '(:session-expiry-interval 3600 :receive-maximum 10
                                        :maximum-packet-size 1000 :topic-alias-maximum 5
                                        :request-response-information 1
                                        :request-problem-information 0
                                        :authentication-method "SCRAM"
                                        :authentication-data #(9 9)
                                        :user-properties (("k" . "v") ("k" . "w"))))))
    (is (same-encoding-p p))
    (let ((d (roundtrip p)))
      (is (string= "client-1" (connect-client-id d)))
      (is (null (connect-clean-start d)))
      (is (= 30 (connect-keep-alive d)))
      (is (string= "user" (connect-username d)))
      (is (equalp (octets 1 2 3) (connect-password d)))
      (is (string= "will/t" (connect-will-topic d)))
      (is (equalp (utf8-encode "bye") (connect-will-payload d)))
      (is (= 2 (connect-will-qos d)))
      (is (connect-will-retain d))
      (is (= 5 (getf (connect-will-properties d) :will-delay-interval)))
      (is (equal '(("k" . "v") ("k" . "w")) (getf (packet-properties d) :user-properties)))
      (is (= 3600 (getf (packet-properties d) :session-expiry-interval))))))

(test roundtrip-connect-password-without-username
  ;; Allowed in MQTT v5 (3.1.2.9).
  (let ((d (roundtrip (make-instance 'connect-packet :client-id "x" :password (octets 7)))))
    (is (null (connect-username d)))
    (is (equalp (octets 7) (connect-password d)))))

(test roundtrip-connack
  (let ((p (make-instance 'connack-packet
                          :session-present t
                          :properties '(:assigned-client-identifier "auto-1" :server-keep-alive 20
                                        :maximum-qos 1 :retain-available 0 :topic-alias-maximum 10
                                        :wildcard-subscription-available 0
                                        :subscription-identifier-available 1
                                        :shared-subscription-available 0
                                        :response-information "resp/"
                                        :server-reference "other:1883"
                                        :reason-string "ok"))))
    (is (same-encoding-p p))
    (let ((d (roundtrip p)))
      (is (packet-session-present d))
      (is (= 0 (packet-reason-code d)))
      (is (= 1 (getf (packet-properties d) :maximum-qos))))))

(test roundtrip-publish
  (let ((p (make-instance 'publish-packet
                          :topic "a/b" :qos 2 :dup t :retain t :id 513 :payload "payload"
                          :properties '(:payload-format-indicator 1 :message-expiry-interval 60
                                        :content-type "text/plain" :response-topic "r/t"
                                        :correlation-data #(1 2) :topic-alias 3
                                        :subscription-identifiers (1 268435455)
                                        :user-properties (("x" . "y"))))))
    (is (same-encoding-p p))
    (let ((d (roundtrip p)))
      (is (string= "a/b" (packet-topic d)))
      (is (and (packet-dup d) (packet-retain d)))
      (is (= 2 (packet-qos d)))
      (is (= 513 (packet-id d)))
      (is (equalp (utf8-encode "payload") (packet-payload d)))
      (is (equal '(1 268435455) (getf (packet-properties d) :subscription-identifiers))))))

(test roundtrip-acks
  (dolist (class '(puback-packet pubrec-packet pubrel-packet pubcomp-packet))
    ;; An error code each packet type allows: PUBREL and PUBCOMP have only 0x92.
    (let ((failure (if (member class '(pubrel-packet pubcomp-packet)) #x92 #x91)))
      (dolist (p (list (make-instance class :id 1)
                       (make-instance class :id 65535 :reason-code failure)
                       (make-instance class :id 2 :reason-code failure
                                              :properties '(:reason-string "no"))))
        (is (same-encoding-p p))
        (let ((d (roundtrip p)))
          (is (eq class (type-of d)))
          (is (= (packet-id p) (packet-id d)))
          (is (= (packet-reason-code p) (packet-reason-code d))))))))

(test roundtrip-subscribe
  (let* ((p (make-instance 'subscribe-packet
                           :id 10
                           :properties '(:subscription-identifiers (42))
                           :subscriptions (list (make-subscription "a/+" :qos 1 :no-local t)
                                                (make-subscription "b/#" :qos 2
                                                                         :retain-as-published t
                                                                         :retain-handling 2))))
         (d (roundtrip p)))
    (is (same-encoding-p p))
    (let ((s1 (first (packet-subscriptions d)))
          (s2 (second (packet-subscriptions d))))
      (is (string= "a/+" (subscription-filter s1)))
      (is (subscription-no-local s1))
      (is (= 2 (subscription-retain-handling s2)))
      (is (subscription-retain-as-published s2)))
    (is (equal '(42) (getf (packet-properties d) :subscription-identifiers)))))

(test roundtrip-others
  (dolist (p (list (make-instance 'suback-packet :id 3 :reason-codes '(0 1 2 #x80))
                   (make-instance 'unsubscribe-packet :id 4 :filters '("a" "b/#"))
                   (make-instance 'unsuback-packet :id 4 :reason-codes '(0 #x11))
                   (make-instance 'disconnect-packet :reason-code #x8E
                                                     :properties '(:session-expiry-interval 0
                                                                   :server-reference "x"))
                   (make-instance 'auth-packet :reason-code #x18
                                               :properties '(:authentication-method "M"
                                                             :authentication-data #(1)))))
    (is (same-encoding-p p))))

;;; Malformed input

(test malformed-packets
  ;; SUBSCRIBE must have flags 0010
  (signals-reason (#x81) (decode-packet-octets (octets #x80 #x06 #x00 #x01 #x00 #x00 #x01 #x61)))
  ;; reserved CONNECT flag
  (let ((good (encode-packet (make-instance 'connect-packet :client-id "a"))))
    (setf (aref good 9) (logior (aref good 9) 1))
    (signals-reason (#x81) (decode-packet-octets good)))
  ;; QoS 3
  (signals-reason (#x81) (decode-packet-octets (octets #x36 #x03 #x00 #x01 #x61)))
  ;; DUP on QoS 0
  (signals-reason (#x81) (decode-packet-octets (octets #x38 #x04 #x00 #x01 #x61 #x00)))
  ;; packet identifier 0
  (signals-reason (#x82) (decode-packet-octets (octets #x40 #x02 #x00 #x00)))
  ;; trailing bytes in PINGREQ
  (signals-reason (#x81) (decode-packet-octets (octets #xC0 #x01 #x00)))
  ;; remaining length larger than data
  (signals-reason (#x81) (decode-packet-octets (octets #x40 #x05 #x00 #x01)))
  ;; reserved packet type 0
  (signals-reason (#x81) (decode-packet-octets (octets #x00 #x00)))
  ;; SUBSCRIBE with no filters
  (signals-reason (#x82) (decode-packet-octets (octets #x82 #x03 #x00 #x01 #x00)))
  ;; reserved subscription option bits
  (signals-reason (#x81) (decode-packet-octets (octets #x82 #x07 #x00 #x01 #x00 #x00 #x01 #x61 #xC0)))
  ;; retain handling 3
  (signals-reason (#x82) (decode-packet-octets (octets #x82 #x07 #x00 #x01 #x00 #x00 #x01 #x61 #x30))))

(test malformed-properties
  ;; Duplicate property: two session expiry intervals in DISCONNECT
  (signals-reason (#x82) (decode-packet-octets
                          (octets #xE0 #x0C #x00 #x0A #x11 0 0 0 1 #x11 0 0 0 2)))
  ;; Property not valid in packet: topic alias in DISCONNECT
  (signals-reason (#x81) (decode-packet-octets (octets #xE0 #x05 #x00 #x03 #x23 #x00 #x01)))
  ;; Unknown property identifier
  (signals-reason (#x81) (decode-packet-octets (octets #xE0 #x03 #x00 #x01 #x7F)))
  ;; Receive maximum of zero in CONNACK
  (signals-reason (#x82) (decode-packet-octets (octets #x20 #x06 #x00 #x00 #x03 #x21 #x00 #x00)))
  ;; Property length past the end
  (signals-reason (#x81) (decode-packet-octets (octets #xE0 #x02 #x00 #x09))))

(test outgoing-property-validation
  (signals mqtt-error (encode-packet (make-instance 'disconnect-packet
                                                    :properties '(:topic-alias 1))))
  (signals mqtt-error (encode-packet (make-instance 'publish-packet :topic "a"
                                                                    :properties '(:bogus 1))))
  (signals mqtt-error (encode-packet (make-instance 'connect-packet
                                                    :properties '(:receive-maximum 0)))))

(test unsupported-protocol-version
  (let ((v311 (octets #x10 #x0D #x00 #x04 #x4D #x51 #x54 #x54 #x04 #x02 #x00 #x3C #x00 #x01 #x61)))
    (handler-case (progn (decode-packet-octets v311) (fail "no error"))
      (unsupported-protocol-version (e)
        (is (= #x84 (error-reason-code e)))
        (is (= 4 (mqtt5::unsupported-protocol-level e)))))))

;;; Stream reading

(test read-packet-from-stream
  (let ((wire (concatenate '(vector (unsigned-byte 8))
                           (encode-packet (make-instance 'pingreq-packet))
                           (encode-packet (make-instance 'publish-packet :topic "t" :payload "xyz")))))
    (flexi-like-stream-test wire)))

(defun flexi-like-stream-test (wire)
  (let ((path (format nil "~a/mqtt5-wire-~d.bin"
                      (string-right-trim "/" (namestring (uiop:temporary-directory)))
                      (random 100000000))))
    (unwind-protect
         (progn
           (with-open-file (out path :direction :output :element-type '(unsigned-byte 8)
                                     :if-exists :supersede)
             (write-sequence wire out))
           (with-open-file (in path :element-type '(unsigned-byte 8))
             (is (typep (read-packet in) 'pingreq-packet))
             (is (string= "t" (packet-topic (read-packet in))))
             (is (null (read-packet in))))
           (with-open-file (in path :element-type '(unsigned-byte 8))
             (read-packet in)
             (signals-reason (#x95) (read-packet in :maximum-packet-size 5))))
      (ignore-errors (delete-file path)))))

;;; READ-SEQUENCE may return before the sequence is full without the stream
;;; being at its end, as pure-tls does when the next TLS record has not arrived.
;;; READ-PACKET must keep reading until the body is complete.

#+sbcl
(test read-packet-short-reads
  (let* ((payload (let ((v (make-array 1000 :element-type '(unsigned-byte 8))))
                    (dotimes (i (length v) v) (setf (aref v i) (mod i 251)))))
         (wire (concatenate '(vector (unsigned-byte 8))
                            (encode-packet (make-instance 'publish-packet
                                                          :topic "a/b" :payload payload))
                            (encode-packet (make-instance 'pingreq-packet)))))
    (dolist (chunk '(1 7 300 100000))
      (let* ((in (make-short-read-stream wire chunk))
             (packet (read-packet in)))
        (is (typep packet 'publish-packet) "chunk ~d" chunk)
        (is (string= "a/b" (packet-topic packet)))
        (is (equalp payload (packet-payload packet)) "chunk ~d" chunk)
        ;; Nothing was consumed past the first packet.
        (is (typep (read-packet in) 'pingreq-packet))
        ;; A clean end of stream at a packet boundary.
        (is (null (read-packet in)))))))

#+sbcl
(test read-packet-truncated-body
  (let ((wire (encode-packet (make-instance 'publish-packet
                                            :topic "a/b"
                                            :payload (make-array 1000 :element-type '(unsigned-byte 8)
                                                                      :initial-element 1)))))
    ;; The stream ends part way through the body, on and off a chunk boundary:
    ;; one byte short, mid-body, and two body bytes after the 3-byte fixed header.
    (dolist (chunk '(1 7 300 100000))
      (dolist (cut (list 1 300 (- (length wire) 5)))
        (signals connection-lost
          (read-packet (make-short-read-stream (subseq wire 0 (- (length wire) cut)) chunk)))))
    ;; The stream ends after the fixed header, before any of the body.
    (signals connection-lost (read-packet (make-short-read-stream (subseq wire 0 3) 7)))
    (is (null (read-packet (make-short-read-stream (octets) 7))))))

#+sbcl
(test read-packet-grows-body
  ;; A body larger than the initial buffer is read whole as the buffer grows.
  (let* ((payload (let ((a (make-array 200000 :element-type '(unsigned-byte 8))))
                    (dotimes (i (length a) a) (setf (aref a i) (mod i 251)))))
         (wire (encode-packet (make-instance 'publish-packet :topic "a/b" :payload payload)))
         (packet (read-packet (make-short-read-stream wire 7000))))
    (is (equalp payload (packet-payload packet))))
  ;; A fixed header claiming the largest remaining length, with nothing after
  ;; it, is an end of stream rather than a 256 MB allocation.
  (signals connection-lost
    (read-packet (make-short-read-stream (octets #x30 #xFF #xFF #xFF #x7F) 7))))

(test encode-copies-payloads-whole
  ;; PUT-OCTETS copies a block at a time, from simple vectors, from other
  ;; output buffers (properties) and from any other vector.
  (let* ((payload (let ((a (make-array 70000 :element-type '(unsigned-byte 8))))
                    (dotimes (i (length a) a) (setf (aref a i) (mod (* i 7) 256)))))
         (props '(:user-properties (("k" . "v") ("big" . "x")) :content-type "a/b"))
         (decoded (roundtrip (make-instance 'publish-packet :topic "t/u" :qos 1 :id 9
                                                            :payload payload
                                                            :properties props))))
    (is (equalp payload (packet-payload decoded)))
    (is (equal (getf props :user-properties)
               (getf (packet-properties decoded) :user-properties)))
    (is (equal "a/b" (getf (packet-properties decoded) :content-type))))
  (let ((adjustable (make-array 3 :element-type '(unsigned-byte 8) :adjustable t
                                  :fill-pointer 3 :initial-contents '(1 2 3))))
    (is (equalp (octets 1 2 3)
                (packet-payload (roundtrip (make-instance 'publish-packet :topic "t"
                                                                          :payload adjustable))))))
  (let ((buf (make-obuf 1)))
    (mqtt5::put-octets buf (octets 1 2 3 4 5) :start 1 :end 4)
    (mqtt5::put-octets buf #(9 8))
    (is (equalp (octets 2 3 4 9 8) (obuf-octets buf)))))

;;; Reason codes a packet type does not allow are a protocol error, with
;;; restarts to accept them or substitute another code.

(test invalid-reason-codes
  ;; PUBACK 0x92 (PUBREL/PUBCOMP only), PUBREL 0x80, SUBACK 0x03, UNSUBACK
  ;; 0x01, CONNACK 0x04, DISCONNECT 0x01 and AUTH 0x80 are all invalid.
  (dolist (wire (list (octets #x40 #x03 #x00 #x01 #x92)
                      (octets #x62 #x03 #x00 #x01 #x80)
                      (octets #x90 #x04 #x00 #x01 #x00 #x03)
                      (octets #xB0 #x04 #x00 #x01 #x00 #x01)
                      (octets #x20 #x03 #x00 #x04 #x00)
                      (octets #xE0 #x01 #x01)
                      (octets #xF0 #x01 #x80)))
    (signals-reason (#x82) (decode-packet-octets wire))
    (signals invalid-reason-code (decode-packet-octets wire)))
  (handler-case (decode-packet-octets (octets #x40 #x03 #x00 #x01 #x92))
    (invalid-reason-code (e)
      (is (= #x92 (invalid-reason-code-code e)))
      (is (eq :puback (invalid-reason-code-packet-kind e)))))
  ;; Every PUBACK and DISCONNECT reason code the specification lists decodes.
  (dolist (code '(#x00 #x10 #x80 #x83 #x87 #x90 #x91 #x97 #x99))
    (is (= code (packet-reason-code (decode-packet-octets (octets #x40 #x03 #x00 #x01 code))))))
  (dolist (code '(#x00 #x04 #x80 #x81 #x82 #x83 #x87 #x89 #x8B #x8C #x8D #x8E #x8F
                  #x90 #x93 #x94 #x95 #x96 #x97 #x98 #x99 #x9A #x9B #x9C #x9D #x9E
                  #x9F #xA0 #xA1 #xA2))
    (is (= code (packet-reason-code (decode-packet-octets (octets #xE0 #x01 code))))))
  (is (valid-reason-code-p #x92 :pubcomp))
  (is (not (valid-reason-code-p #x04 :connack))))

(test invalid-reason-code-restarts
  ;; ACCEPT-REASON-CODE keeps the code as received.
  (let ((p (handler-bind ((invalid-reason-code #'accept-reason-code))
             (decode-packet-octets (octets #x40 #x03 #x00 #x07 #x92)))))
    (is (typep p 'puback-packet))
    (is (= 7 (packet-id p)))
    (is (= #x92 (packet-reason-code p))))
  ;; USE-VALUE substitutes another, here for one code in a SUBACK list.
  (let ((p (handler-bind ((invalid-reason-code (lambda (c)
                                                 (declare (ignore c))
                                                 (use-value #x80))))
             (decode-packet-octets (octets #x90 #x05 #x00 #x01 #x00 #x01 #x03)))))
    (is (equal '(1 #x80) (packet-reason-codes p))))
  ;; With no restart in effect the function declines, like CL:CONTINUE.
  (is (null (accept-reason-code (make-condition 'invalid-reason-code :code 1 :packet-kind :auth))))
  ;; Through READ-PACKET as well.
  (let ((p (handler-bind ((invalid-reason-code #'accept-reason-code))
             (read-packet (make-short-read-stream (octets #xF0 #x01 #x80) 1)))))
    (is (= #x80 (packet-reason-code p)))))

;;; Fuzzing. Mutated encodings of valid packets must decode to a packet or
;;; signal MQTT-PROTOCOL-VIOLATION or CONNECTION-LOST, never anything else,
;;; and whatever decodes must re-encode to a fixpoint.

(defun fuzz-corpus ()
  (mapcar #'encode-packet
          (list (make-instance 'connect-packet
                               :client-id "c" :username "u" :password (octets 1)
                               :will-topic "w" :will-payload "p" :will-qos 1
                               :will-properties '(:will-delay-interval 5 :user-properties (("a" . "1")))
                               :properties '(:session-expiry-interval 10 :receive-maximum 5
                                             :authentication-method "M" :authentication-data #(9)))
                (make-instance 'connack-packet :session-present t
                                               :properties '(:assigned-client-identifier "x"
                                                             :maximum-qos 1 :reason-string "ok"))
                (make-instance 'publish-packet :topic "a/b" :qos 2 :id 7 :payload "payload"
                                               :properties '(:content-type "t" :correlation-data #(1)
                                                             :topic-alias 3
                                                             :subscription-identifiers (1 300)))
                (make-instance 'puback-packet :id 1 :reason-code #x10
                                              :properties '(:reason-string "r"))
                (make-instance 'pubrel-packet :id 2)
                (make-instance 'subscribe-packet
                               :id 3 :properties '(:subscription-identifiers (42))
                               :subscriptions (list (make-subscription "a/+" :qos 1 :no-local t)
                                                    (make-subscription "$share/g/b/#" :qos 2)))
                (make-instance 'suback-packet :id 3 :reason-codes '(0 1 #x80))
                (make-instance 'unsubscribe-packet :id 4 :filters '("a" "b/#"))
                (make-instance 'unsuback-packet :id 4 :reason-codes '(0 #x11))
                (make-instance 'pingreq-packet)
                (make-instance 'disconnect-packet :reason-code #x8E
                                                  :properties '(:server-reference "s"))
                (make-instance 'auth-packet :reason-code #x18
                                            :properties '(:authentication-method "M")))))

(defun fuzz-mutate (wire corpus)
  (let ((l (coerce wire 'list)))
    (dotimes (_ (1+ (random 4)))
      (let* ((n (length l))
             (i (random (1+ n))))
        (setf l (case (random 6)
                  (0 (if (< i n) (progn (setf (nth i l) (logxor (nth i l) (ash 1 (random 8)))) l) l))
                  (1 (if (< i n) (progn (setf (nth i l) (random 256)) l) l))
                  (2 (append (subseq l 0 i) (list (random 256)) (subseq l i)))
                  (3 (if (< i n) (append (subseq l 0 i) (subseq l (1+ i))) l))
                  (4 (subseq l 0 i))
                  (t (append (subseq l 0 i)
                             (let ((o (coerce (nth (random (length corpus)) corpus) 'list)))
                               (subseq o (random (1+ (length o)))))))))))
    ;; Mostly rewrite the remaining length to fit, so mutations reach the
    ;; body decoders rather than stopping at the framing.
    (when (and (> (length l) 1) (< (random 10) 8))
      (let ((body (nthcdr (1+ (loop for k from 1 below (min 5 (length l))
                                    while (logbitp 7 (nth k l)) finally (return k)))
                          l))
            (buf (make-obuf)))
        (put-varint buf (length body))
        (setf l (append (list (first l)) (coerce (obuf-octets buf) 'list) body))))
    (coerce l '(simple-array (unsigned-byte 8) (*)))))

#+sbcl
(test codec-fuzz
  (let ((*random-state* (sb-ext:seed-random-state 20261211))
        (corpus (fuzz-corpus))
        (failures '()))
    (dotimes (i 20000)
      (let ((input (fuzz-mutate (nth (random (length corpus)) corpus) corpus)))
        (flet ((fail-on (what c)
                 (push (format nil "~a on ~a: ~a" what (hex input) c) failures)))
          (handler-case
              (progn
                (handler-case (read-packet (make-short-read-stream input (1+ (random 64))))
                  ((or mqtt-protocol-violation connection-lost) () nil))
                (let ((p (handler-case (decode-packet-octets input)
                           (mqtt-protocol-violation () nil))))
                  (when p
                    (let ((wire (encode-packet p)))
                      (unless (equalp wire (encode-packet (decode-packet-octets wire)))
                        (fail-on "re-encoding is not a fixpoint" (type-of p)))))))
            (error (c) (fail-on (type-of c) c))))))
    (is (null failures) "~{~a~%~}" (subseq failures 0 (min 5 (length failures))))))
