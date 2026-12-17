;;;; codec.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Wire encoding and decoding of MQTT v5 control packets (section 3).

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; Encoding

(defgeneric encode-body (packet buf)
  (:documentation "Append the variable header and payload of PACKET to BUF and
return the four fixed-header flag bits."))

(defun encode-packet (packet)
  "Return the complete wire encoding of PACKET as an octet vector."
  (let* ((body (make-obuf 64))
         (flags (encode-body packet body))
         (len (fill-pointer body))
         (out (make-octets (+ 1 (varint-size len) len)))
         (hdr (make-obuf 5)))
    (put-u8 hdr (logior (ash (packet-type-code packet) 4) flags))
    (put-varint hdr len)
    (replace out hdr)
    (sb-kernel:with-array-data ((data body) (offset) (end))
      (declare (ignore end))
      (replace out (the octets data) :start1 (fill-pointer hdr)
                                     :start2 offset :end2 (+ offset len)))
    out))

(defun check-packet-id (id)
  (unless (and (integerp id) (<= 1 id 65535))
    (error 'mqtt-error :message (format nil "invalid packet identifier ~s" id))))

(defun check-qos (qos)
  (unless (member qos '(0 1 2))
    (error 'mqtt-error :message (format nil "invalid QoS ~s" qos))))

(defun payload-octets (payload)
  (etypecase payload
    (null +empty-octets+)
    (string (utf8-encode payload :allow-nul t))
    (vector (ensure-octets payload))))

(defmethod encode-body ((p connect-packet) buf)
  (put-string buf (connect-protocol-name p))
  (put-u8 buf (connect-protocol-level p))
  (let ((will (connect-will-topic p)))
    (when will (check-qos (connect-will-qos p)))
    (put-u8 buf (logior (if (connect-username p) #x80 0)
                        (if (connect-password p) #x40 0)
                        (if (and will (connect-will-retain p)) #x20 0)
                        (if will (ash (connect-will-qos p) 3) 0)
                        (if will #x04 0)
                        (if (connect-clean-start p) #x02 0))))
  (put-u16 buf (connect-keep-alive p))
  (encode-properties buf (packet-properties p) :connect)
  (put-string buf (connect-client-id p))
  (when (connect-will-topic p)
    (encode-properties buf (connect-will-properties p) :will)
    (put-string buf (connect-will-topic p))
    (put-binary buf (payload-octets (connect-will-payload p))))
  (when (connect-username p)
    (put-string buf (connect-username p)))
  (when (connect-password p)
    (put-binary buf (payload-octets (connect-password p))))
  0)

(defmethod encode-body ((p connack-packet) buf)
  (put-u8 buf (if (packet-session-present p) 1 0))
  (put-u8 buf (packet-reason-code p))
  (encode-properties buf (packet-properties p) :connack)
  0)

(defmethod encode-body ((p publish-packet) buf)
  (let ((qos (packet-qos p)))
    (check-qos qos)
    (put-string buf (packet-topic p))
    (when (plusp qos)
      (check-packet-id (packet-id p))
      (put-u16 buf (packet-id p)))
    (encode-properties buf (packet-properties p) :publish)
    (put-octets buf (payload-octets (packet-payload p)))
    (logior (if (and (plusp qos) (packet-dup p)) #x08 0)
            (ash qos 1)
            (if (packet-retain p) #x01 0))))

(defun encode-ack-body (p buf kind)
  (check-packet-id (packet-id p))
  (put-u16 buf (packet-id p))
  (let ((rc (packet-reason-code p))
        (props (packet-properties p)))
    (cond
      ((and (zerop rc) (null props)))
      ((null props) (put-u8 buf rc))
      (t (put-u8 buf rc)
         (encode-properties buf props kind)))))

(defmethod encode-body ((p puback-packet) buf) (encode-ack-body p buf :puback) 0)
(defmethod encode-body ((p pubrec-packet) buf) (encode-ack-body p buf :pubrec) 0)
(defmethod encode-body ((p pubrel-packet) buf) (encode-ack-body p buf :pubrel) 2)
(defmethod encode-body ((p pubcomp-packet) buf) (encode-ack-body p buf :pubcomp) 0)

(defmethod encode-body ((p subscribe-packet) buf)
  (check-packet-id (packet-id p))
  (put-u16 buf (packet-id p))
  (encode-properties buf (packet-properties p) :subscribe)
  (unless (packet-subscriptions p)
    (error 'mqtt-error :message "SUBSCRIBE needs at least one topic filter"))
  (dolist (s (packet-subscriptions p))
    (put-string buf (subscription-filter s))
    (put-u8 buf (logior (subscription-qos s)
                        (if (subscription-no-local s) #x04 0)
                        (if (subscription-retain-as-published s) #x08 0)
                        (ash (subscription-retain-handling s) 4))))
  2)

(defmethod encode-body ((p suback-packet) buf)
  (put-u16 buf (packet-id p))
  (encode-properties buf (packet-properties p) :suback)
  (dolist (rc (packet-reason-codes p)) (put-u8 buf rc))
  0)

(defmethod encode-body ((p unsubscribe-packet) buf)
  (check-packet-id (packet-id p))
  (put-u16 buf (packet-id p))
  (encode-properties buf (packet-properties p) :unsubscribe)
  (unless (packet-filters p)
    (error 'mqtt-error :message "UNSUBSCRIBE needs at least one topic filter"))
  (dolist (f (packet-filters p)) (put-string buf f))
  2)

(defmethod encode-body ((p unsuback-packet) buf)
  (put-u16 buf (packet-id p))
  (encode-properties buf (packet-properties p) :unsuback)
  (dolist (rc (packet-reason-codes p)) (put-u8 buf rc))
  0)

(defmethod encode-body ((p pingreq-packet) buf) (declare (ignore buf)) 0)
(defmethod encode-body ((p pingresp-packet) buf) (declare (ignore buf)) 0)

(defun encode-reason-body (p buf kind)
  (let ((rc (packet-reason-code p))
        (props (packet-properties p)))
    (unless (and (zerop rc) (null props))
      (put-u8 buf rc)
      (when props
        (encode-properties buf props kind)))))

(defmethod encode-body ((p disconnect-packet) buf) (encode-reason-body p buf :disconnect) 0)
(defmethod encode-body ((p auth-packet) buf) (encode-reason-body p buf :auth) 0)

;;; ------------------------------------------------------------------
;;; Decoding

(defun expect-end (ib what)
  (unless (zerop (ibuf-remaining ib))
    (malformed "~d unexpected trailing bytes in ~a" (ibuf-remaining ib) what)))

(defun get-packet-id (ib)
  (let ((id (get-u16 ib "packet identifier")))
    (when (zerop id)
      (protocol-violation "packet identifier 0 is not allowed"))
    id))

(defun decode-connect (ib)
  (let ((name (get-string ib "protocol name"))
        (level (get-u8 ib "protocol level")))
    (unless (string= name "MQTT")
      (if (and (string= name "MQIsdp") (= level 3))
          (error 'unsupported-protocol-version :level level
                                               :message "MQTT 3.1 is not supported")
          (malformed "unknown protocol name ~s" name)))
    (unless (= level 5)
      (error 'unsupported-protocol-version
             :level level
             :message (format nil "protocol level ~d is not supported" level)))
    (let* ((flags (get-u8 ib "connect flags"))
           (keep-alive (get-u16 ib "keep alive"))
           (properties (decode-properties ib :connect))
           (will-flag (logbitp 2 flags))
           (will-qos (ldb (byte 2 3) flags))
           (will-retain (logbitp 5 flags)))
      (when (logbitp 0 flags)
        (malformed "reserved connect flag is set"))
      (when (= will-qos 3)
        (malformed "will QoS 3"))
      (when (and (not will-flag) (or (plusp will-qos) will-retain))
        (malformed "will QoS or will retain set without will flag"))
      (let ((p (make-instance 'connect-packet
                              :protocol-name name
                              :protocol-level level
                              :clean-start (logbitp 1 flags)
                              :keep-alive keep-alive
                              :properties properties
                              :client-id (get-string ib "client identifier"))))
        (when will-flag
          (setf (connect-will-properties p) (decode-properties ib :will)
                (connect-will-topic p) (get-string ib "will topic")
                (connect-will-payload p) (get-binary ib "will payload")
                (connect-will-qos p) will-qos
                (connect-will-retain p) will-retain))
        (when (logbitp 7 flags)
          (setf (connect-username p) (get-string ib "user name")))
        (when (logbitp 6 flags)
          (setf (connect-password p) (get-binary ib "password")))
        (expect-end ib "CONNECT")
        p))))

(defun decode-connack (ib)
  (let ((ack-flags (get-u8 ib "connect acknowledge flags")))
    (unless (zerop (logand ack-flags #xFE))
      (malformed "reserved CONNACK flags are set"))
    (let* ((rc (check-reason-code (get-u8 ib "reason code") :connack))
           (props (decode-properties ib :connack)))
      (expect-end ib "CONNACK")
      (make-instance 'connack-packet :session-present (logbitp 0 ack-flags)
                                     :reason-code rc :properties props))))

(defun decode-publish (ib flags)
  (let ((qos (ldb (byte 2 1) flags))
        (dup (logbitp 3 flags))
        (retain (logbitp 0 flags)))
    (when (= qos 3) (malformed "PUBLISH with QoS 3"))
    (when (and dup (zerop qos)) (malformed "DUP set on a QoS 0 PUBLISH"))
    (let* ((topic (get-string ib "topic name"))
           (id (when (plusp qos) (get-packet-id ib)))
           (props (decode-properties ib :publish)))
      (make-instance 'publish-packet :dup dup :qos qos :retain retain :topic topic
                                     :id id :properties props
                                     :payload (get-rest ib)))))

(defun decode-ack (ib class kind)
  (let ((id (get-packet-id ib))
        (rc 0) (props nil))
    (when (plusp (ibuf-remaining ib))
      (setf rc (check-reason-code (get-u8 ib "reason code") kind))
      (when (plusp (ibuf-remaining ib))
        (setf props (decode-properties ib kind))))
    (expect-end ib (symbol-name kind))
    (make-instance class :id id :reason-code rc :properties props)))

(defun decode-subscribe (ib)
  (let* ((id (get-packet-id ib))
         (props (decode-properties ib :subscribe))
         (subs '()))
    (loop while (plusp (ibuf-remaining ib))
          do (let* ((filter (get-string ib "topic filter"))
                    (opts (get-u8 ib "subscription options"))
                    (qos (ldb (byte 2 0) opts))
                    (rh (ldb (byte 2 4) opts)))
               (unless (zerop (ldb (byte 2 6) opts))
                 (malformed "reserved subscription option bits are set"))
               (when (= qos 3) (malformed "subscription QoS 3"))
               (when (= rh 3) (protocol-violation "retain handling 3"))
               (push (make-subscription filter :qos qos
                                               :no-local (logbitp 2 opts)
                                               :retain-as-published (logbitp 3 opts)
                                               :retain-handling rh)
                     subs)))
    (unless subs (protocol-violation "SUBSCRIBE without topic filters"))
    (make-instance 'subscribe-packet :id id :properties props
                                     :subscriptions (nreverse subs))))

(defun decode-suback (ib class kind)
  (let* ((id (get-packet-id ib))
         (props (decode-properties ib kind))
         (codes (loop while (plusp (ibuf-remaining ib))
                      collect (check-reason-code (get-u8 ib) kind))))
    (make-instance class :id id :properties props :reason-codes codes)))

(defun decode-unsubscribe (ib)
  (let* ((id (get-packet-id ib))
         (props (decode-properties ib :unsubscribe))
         (filters (loop while (plusp (ibuf-remaining ib))
                        collect (get-string ib "topic filter"))))
    (unless filters (protocol-violation "UNSUBSCRIBE without topic filters"))
    (make-instance 'unsubscribe-packet :id id :properties props :filters filters)))

(defun decode-reason (ib class kind)
  (let ((rc 0) (props nil))
    (when (plusp (ibuf-remaining ib))
      (setf rc (check-reason-code (get-u8 ib "reason code") kind))
      (when (plusp (ibuf-remaining ib))
        (setf props (decode-properties ib kind))))
    (expect-end ib (symbol-name kind))
    (make-instance class :reason-code rc :properties props)))

(defun required-flags (type)
  (if (member type (list +pubrel+ +subscribe+ +unsubscribe+)) 2 0))

(defun decode-packet (type flags body)
  "Decode one packet given its type nibble, flag nibble and body octets."
  (unless (= type +publish+)
    (unless (= flags (required-flags type))
      (malformed "invalid fixed header flags 0x~x for packet type ~d" flags type)))
  (let ((ib (make-ibuf (ensure-octets body))))
    (case type
      (#.+connect+ (decode-connect ib))
      (#.+connack+ (decode-connack ib))
      (#.+publish+ (decode-publish ib flags))
      (#.+puback+ (decode-ack ib 'puback-packet :puback))
      (#.+pubrec+ (decode-ack ib 'pubrec-packet :pubrec))
      (#.+pubrel+ (decode-ack ib 'pubrel-packet :pubrel))
      (#.+pubcomp+ (decode-ack ib 'pubcomp-packet :pubcomp))
      (#.+subscribe+ (decode-subscribe ib))
      (#.+suback+ (decode-suback ib 'suback-packet :suback))
      (#.+unsubscribe+ (decode-unsubscribe ib))
      (#.+unsuback+ (decode-suback ib 'unsuback-packet :unsuback))
      (#.+pingreq+ (expect-end ib "PINGREQ") (make-instance 'pingreq-packet))
      (#.+pingresp+ (expect-end ib "PINGRESP") (make-instance 'pingresp-packet))
      (#.+disconnect+ (decode-reason ib 'disconnect-packet :disconnect))
      (#.+auth+ (decode-reason ib 'auth-packet :auth))
      (t (malformed "reserved packet type ~d" type)))))

(defun decode-packet-octets (octets)
  "Decode a complete packet (fixed header included) from OCTETS."
  (let* ((ib (make-ibuf (ensure-octets octets)))
         (b1 (get-u8 ib "fixed header"))
         (len (get-varint ib "remaining length")))
    (unless (= len (ibuf-remaining ib))
      (malformed "remaining length ~d but ~d bytes present" len (ibuf-remaining ib)))
    (decode-packet (ash b1 -4) (logand b1 #x0F) (get-rest ib))))

;;; ------------------------------------------------------------------
;;; Stream I/O

(defconstant +initial-body-size+ 65536
  "Octets READ-PACKET allocates for a body before any of it has arrived.")

(defun read-packet (stream &key maximum-packet-size)
  "Read and decode one packet from binary STREAM. Returns NIL on a clean end of
file at a packet boundary. The second value is the packet's size in bytes.
Signals CONNECTION-LOST on EOF within a packet and
MQTT-PROTOCOL-VIOLATION (reason 0x95) if the packet would exceed
MAXIMUM-PACKET-SIZE."
  (let ((b1 (read-byte stream nil nil)))
    (unless b1 (return-from read-packet nil))
    (let ((len (read-varint-from-stream stream)))
      (when (and maximum-packet-size
                 (> (+ 1 (varint-size len) len) maximum-packet-size))
        (violation #x95 "incoming packet of ~d bytes exceeds the maximum of ~d"
                   (+ 1 (varint-size len) len) maximum-packet-size))
      ;; The remaining length comes from the peer, so the body buffer starts
      ;; small and grows only as bytes actually arrive: a fixed header alone
      ;; cannot make us allocate up to 256 MB.
      (let ((body (make-octets (min len +initial-body-size+)))
            (got 0))
        ;; READ-SEQUENCE may return early without being at end of file:
        ;; pure-tls returns what it has when the next TLS record has not
        ;; arrived yet, which happens with any body larger than one record.
        ;; Only a read that makes no progress is the end of the stream.
        (loop while (< got len)
              do (when (= got (length body))
                   (let ((bigger (make-octets (min len (* 2 (length body))))))
                     (replace bigger body)
                     (setf body bigger)))
                 (let ((pos (read-sequence body stream :start got)))
                   (when (= pos got)
                     (error 'connection-lost :message "end of stream inside packet"))
                   (setf got pos)))
        (values (decode-packet (ash b1 -4) (logand b1 #x0F) body)
                (+ 1 (varint-size len) len))))))

(defun write-packet (packet stream)
  (write-sequence (encode-packet packet) stream)
  (finish-output stream)
  packet)
