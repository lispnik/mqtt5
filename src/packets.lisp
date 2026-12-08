;;;; packets.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Packet objects. Accessors are generic so that, e.g., PACKET-ID works on
;;;; every packet type that carries a packet identifier.

(in-package #:mqtt5)

(defconstant +connect+ 1)
(defconstant +connack+ 2)
(defconstant +publish+ 3)
(defconstant +puback+ 4)
(defconstant +pubrec+ 5)
(defconstant +pubrel+ 6)
(defconstant +pubcomp+ 7)
(defconstant +subscribe+ 8)
(defconstant +suback+ 9)
(defconstant +unsubscribe+ 10)
(defconstant +unsuback+ 11)
(defconstant +pingreq+ 12)
(defconstant +pingresp+ 13)
(defconstant +disconnect+ 14)
(defconstant +auth+ 15)

(defclass packet ()
  ((properties :initarg :properties :initform nil :accessor packet-properties)))

(defgeneric packet-kind (packet)
  (:documentation "Keyword naming the packet type, as used in property tables."))

(defgeneric packet-type-code (packet))

(defmacro defpacket (name kind code (&rest slots))
  `(progn
     (defclass ,name (packet)
       ,(mapcar (lambda (s)
                  (destructuring-bind (slot-name &key (initform nil) accessor) s
                    `(,slot-name :initarg ,(intern (symbol-name slot-name) :keyword)
                                 :initform ,initform
                                 :accessor ,(or accessor
                                                (intern (format nil "PACKET-~a" slot-name))))))
                slots))
     (defmethod packet-kind ((p ,name)) ,kind)
     (defmethod packet-type-code ((p ,name)) ,code)))

(defpacket connect-packet :connect +connect+
  ((protocol-name :initform "MQTT" :accessor connect-protocol-name)
   (protocol-level :initform 5 :accessor connect-protocol-level)
   (clean-start :initform t :accessor connect-clean-start)
   (keep-alive :initform 60 :accessor connect-keep-alive)
   (client-id :initform "" :accessor connect-client-id)
   (will-topic :accessor connect-will-topic)
   (will-payload :accessor connect-will-payload)
   (will-qos :initform 0 :accessor connect-will-qos)
   (will-retain :accessor connect-will-retain)
   (will-properties :accessor connect-will-properties)
   (username :accessor connect-username)
   (password :accessor connect-password)))

(defpacket connack-packet :connack +connack+
  ((session-present)
   (reason-code :initform 0)))

(defpacket publish-packet :publish +publish+
  ((dup)
   (qos :initform 0)
   (retain)
   (topic :initform "")
   (id)
   (payload :initform +empty-octets+)))

(defpacket puback-packet :puback +puback+ ((id) (reason-code :initform 0)))
(defpacket pubrec-packet :pubrec +pubrec+ ((id) (reason-code :initform 0)))
(defpacket pubrel-packet :pubrel +pubrel+ ((id) (reason-code :initform 0)))
(defpacket pubcomp-packet :pubcomp +pubcomp+ ((id) (reason-code :initform 0)))

(defpacket subscribe-packet :subscribe +subscribe+ ((id) (subscriptions)))
(defpacket suback-packet :suback +suback+ ((id) (reason-codes)))
(defpacket unsubscribe-packet :unsubscribe +unsubscribe+ ((id) (filters)))
(defpacket unsuback-packet :unsuback +unsuback+ ((id) (reason-codes)))
(defpacket pingreq-packet :pingreq +pingreq+ ())
(defpacket pingresp-packet :pingresp +pingresp+ ())
(defpacket disconnect-packet :disconnect +disconnect+ ((reason-code :initform 0)))
(defpacket auth-packet :auth +auth+ ((reason-code :initform 0)))

(defstruct (subscription (:constructor make-subscription
                             (filter &key (qos 0) no-local retain-as-published
                                       (retain-handling 0))))
  "One topic filter and its subscription options (3.8.3.1)."
  (filter "" :type string)
  (qos 0 :type (integer 0 2))
  (no-local nil)
  (retain-as-published nil)
  (retain-handling 0 :type (integer 0 2)))

(defmethod print-object ((p packet) stream)
  (print-unreadable-object (p stream :type t)
    (when (and (slot-exists-p p 'id) (slot-boundp p 'id) (slot-value p 'id))
      (format stream "id=~d " (slot-value p 'id)))
    (when (and (slot-exists-p p 'topic) (slot-boundp p 'topic))
      (format stream "topic=~s qos=~d " (slot-value p 'topic) (slot-value p 'qos)))
    (when (and (slot-exists-p p 'reason-code) (slot-boundp p 'reason-code))
      (format stream "rc=0x~2,'0x " (slot-value p 'reason-code)))
    (format stream "~@[~s~]" (packet-properties p))))

(defun make-packet (class &rest initargs)
  (apply #'make-instance class initargs))
