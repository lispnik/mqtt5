;;;; properties.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; MQTT v5 properties, section 2.2.2. In Lisp, properties are a plist keyed by
;;;; keyword. The two properties that may repeat are kept as lists:
;;;;   :user-properties          list of (name . value) string conses
;;;;   :subscription-identifiers list of integers
;;;; Every other property holds a single value.

(in-package #:mqtt5)

(defstruct (property-def (:constructor make-property-def (id name type packets)))
  id name type packets)

(defparameter +property-definitions+
  ;;  id    keyword                              type      packets
  '((#x01 :payload-format-indicator            :byte     (:publish :will))
    (#x02 :message-expiry-interval             :u32      (:publish :will))
    (#x03 :content-type                        :string   (:publish :will))
    (#x08 :response-topic                      :string   (:publish :will))
    (#x09 :correlation-data                    :binary   (:publish :will))
    (#x0B :subscription-identifiers            :varint   (:publish :subscribe))
    (#x11 :session-expiry-interval             :u32      (:connect :connack :disconnect))
    (#x12 :assigned-client-identifier          :string   (:connack))
    (#x13 :server-keep-alive                   :u16      (:connack))
    (#x15 :authentication-method               :string   (:connect :connack :auth))
    (#x16 :authentication-data                 :binary   (:connect :connack :auth))
    (#x17 :request-problem-information         :byte     (:connect))
    (#x18 :will-delay-interval                 :u32      (:will))
    (#x19 :request-response-information        :byte     (:connect))
    (#x1A :response-information                :string   (:connack))
    (#x1C :server-reference                    :string   (:connack :disconnect))
    (#x1F :reason-string                       :string   (:connack :puback :pubrec :pubrel
                                                          :pubcomp :suback :unsuback
                                                          :disconnect :auth))
    (#x21 :receive-maximum                     :u16      (:connect :connack))
    (#x22 :topic-alias-maximum                 :u16      (:connect :connack))
    (#x23 :topic-alias                         :u16      (:publish))
    (#x24 :maximum-qos                         :byte     (:connack))
    (#x25 :retain-available                    :byte     (:connack))
    (#x26 :user-properties                     :pair     (:connect :connack :publish :will
                                                          :puback :pubrec :pubrel :pubcomp
                                                          :subscribe :suback :unsubscribe
                                                          :unsuback :disconnect :auth))
    (#x27 :maximum-packet-size                 :u32      (:connect :connack))
    (#x28 :wildcard-subscription-available     :byte     (:connack))
    (#x29 :subscription-identifier-available   :byte     (:connack))
    (#x2A :shared-subscription-available       :byte     (:connack))))

(defvar *property-by-id* (make-array 256 :initial-element nil))
(defvar *property-by-name* (make-hash-table :test 'eq))

(loop for (id name type packets) in +property-definitions+
      for def = (make-property-def id name type packets)
      do (setf (aref *property-by-id* id) def
               (gethash name *property-by-name*) def))

(defun repeatable-property-p (name)
  (member name '(:user-properties :subscription-identifiers)))

(defun boolean-byte-property-p (name)
  (member name '(:payload-format-indicator :request-problem-information
                 :request-response-information :maximum-qos :retain-available
                 :wildcard-subscription-available :subscription-identifier-available
                 :shared-subscription-available)))

;;; Encoding

(defun put-property-value (buf type value)
  (ecase type
    (:byte (put-u8 buf value))
    (:u16 (put-u16 buf value))
    (:u32 (put-u32 buf value))
    (:varint (put-varint buf value))
    (:string (put-string buf value))
    (:binary (put-binary buf (ensure-octets value)))
    (:pair (put-string-pair buf value))))

(defun check-outgoing-property (def value)
  (let ((name (property-def-name def)))
    (case (property-def-type def)
      (:byte (unless (typep value '(integer 0 255))
               (error 'mqtt-error :message (format nil "property ~s needs a byte, got ~s" name value)))))
    (when (and (boolean-byte-property-p name) (not (member value '(0 1)))
               (not (eq name :maximum-qos)))
      (error 'mqtt-error :message (format nil "property ~s must be 0 or 1" name)))
    (when (and (eq name :maximum-qos) (not (member value '(0 1))))
      (error 'mqtt-error :message "property :maximum-qos must be 0 or 1 when present"))
    (when (and (member name '(:receive-maximum :maximum-packet-size :topic-alias
                              :subscription-identifiers))
               (eql value 0))
      (error 'mqtt-error :message (format nil "property ~s may not be zero" name)))))

(defun encode-properties (buf properties packet-kind)
  "Append the property length and PROPERTIES (a plist) to BUF, validating that
each property is permitted in PACKET-KIND."
  (let ((body (make-obuf 32)))
    (loop for (name value) on properties by #'cddr
          for def = (gethash name *property-by-name*)
          do (unless def
               (error 'mqtt-error :message (format nil "unknown MQTT property ~s" name)))
             (unless (member packet-kind (property-def-packets def))
               (error 'mqtt-error
                      :message (format nil "property ~s is not allowed in ~a" name packet-kind)))
             (when value
               (if (repeatable-property-p name)
                   (progn
                     (when (and (eq name :subscription-identifiers)
                                (eq packet-kind :subscribe)
                                (cdr value))
                       (error 'mqtt-error
                              :message "SUBSCRIBE carries at most one subscription identifier"))
                     (dolist (v value)
                       (check-outgoing-property def v)
                       (put-varint body (property-def-id def))
                       (put-property-value body (property-def-type def) v)))
                   (progn
                     (check-outgoing-property def value)
                     (put-varint body (property-def-id def))
                     (put-property-value body (property-def-type def) value)))))
    (put-varint buf (fill-pointer body))
    (put-octets buf body)))

;;; Decoding

(defun get-property-value (ib type name)
  (let ((what (string-downcase (symbol-name name))))
    (ecase type
      (:byte (get-u8 ib what))
      (:u16 (get-u16 ib what))
      (:u32 (get-u32 ib what))
      (:varint (get-varint ib what))
      (:string (get-string ib what))
      (:binary (get-binary ib what))
      (:pair (get-string-pair ib)))))

(defun check-incoming-property (name value)
  (cond
    ((and (boolean-byte-property-p name) (not (member value '(0 1))))
     (protocol-violation "property ~(~a~) has invalid value ~d" name value))
    ((and (member name '(:receive-maximum :maximum-packet-size :topic-alias
                         :subscription-identifiers))
          (eql value 0))
     (protocol-violation "property ~(~a~) may not be zero" name))))

(defun decode-properties (ib packet-kind)
  "Read a property length and that many bytes of properties from IB."
  (let* ((len (get-varint ib "property length"))
         (end (+ (ibuf-pos ib) len))
         ;; Entries are (name . values-in-reverse), kept in first-seen order
         ;; (also reversed) so the resulting plist follows the wire order.
         (entries '()))
    (when (> end (ibuf-end ib))
      (malformed "property length ~d exceeds the packet" len))
    (let ((sub (make-ibuf (ibuf-data ib) :pos (ibuf-pos ib) :end end)))
      (loop while (plusp (ibuf-remaining sub))
            do (let* ((id (get-varint sub "property identifier"))
                      (def (and (< id 256) (aref *property-by-id* id))))
                 (unless def
                   (malformed "unknown property identifier 0x~2,'0x" id))
                 (unless (member packet-kind (property-def-packets def))
                   (malformed "property ~(~a~) is not valid in ~a"
                              (property-def-name def) packet-kind))
                 (let* ((name (property-def-name def))
                        (value (get-property-value sub (property-def-type def) name))
                        (entry (assoc name entries)))
                   (check-incoming-property name value)
                   (cond
                     ((null entry) (push (list name value) entries))
                     ((eq name :user-properties) (push value (cdr entry)))
                     ((eq name :subscription-identifiers)
                      (when (eq packet-kind :subscribe)
                        (protocol-violation "more than one subscription identifier"))
                      (push value (cdr entry)))
                     (t (protocol-violation "property ~(~a~) appears more than once" name)))))))
    (setf (ibuf-pos ib) end)
    (loop for (name . values) in (reverse entries)
          append (list name (if (repeatable-property-p name)
                                (reverse values)
                                (first values))))))

(defun property-allowed-p (name packet-kind)
  (let ((def (gethash name *property-by-name*)))
    (and def (member packet-kind (property-def-packets def)) t)))

(defun filter-properties (properties packet-kind)
  "Return the subset of PROPERTIES valid in PACKET-KIND."
  (loop for (k v) on properties by #'cddr
        when (property-allowed-p k packet-kind) append (list k v)))
