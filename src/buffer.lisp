;;;; buffer.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Primitive data representations, MQTT v5 section 1.5.

(in-package #:mqtt5)

(defconstant +max-varint+ 268435455)

;;; Output buffers: adjustable octet vectors with fill pointers.

(defun make-obuf (&optional (size 64))
  (make-array size :element-type 'octet :adjustable t :fill-pointer 0))

(defun obuf-octets (obuf)
  (let ((v (make-octets (fill-pointer obuf))))
    (sb-kernel:with-array-data ((data obuf) (offset) (end))
      (declare (ignore end))
      (replace v (the octets data) :start2 offset :end2 (+ offset (fill-pointer obuf))))
    v))

(declaim (inline put-u8))
(defun put-u8 (buf value)
  (vector-push-extend value buf)
  buf)

(defun put-u16 (buf value)
  (unless (typep value '(unsigned-byte 16))
    (error 'mqtt-error :message (format nil "~s is not a 16-bit unsigned integer" value)))
  (put-u8 buf (ldb (byte 8 8) value))
  (put-u8 buf (ldb (byte 8 0) value)))

(defun put-u32 (buf value)
  (unless (typep value '(unsigned-byte 32))
    (error 'mqtt-error :message (format nil "~s is not a 32-bit unsigned integer" value)))
  (put-u8 buf (ldb (byte 8 24) value))
  (put-u8 buf (ldb (byte 8 16) value))
  (put-u8 buf (ldb (byte 8 8) value))
  (put-u8 buf (ldb (byte 8 0) value)))

(defun varint-size (value)
  (cond ((< value 128) 1)
        ((< value 16384) 2)
        ((< value 2097152) 3)
        (t 4)))

(defun put-varint (buf value)
  (unless (and (integerp value) (<= 0 value +max-varint+))
    (error 'mqtt-error
           :message (format nil "~s is out of range for a variable byte integer" value)))
  (loop
    (let ((byte (logand value #x7F)))
      (setf value (ash value -7))
      (if (plusp value)
          (put-u8 buf (logior byte #x80))
          (progn (put-u8 buf byte) (return)))))
  buf)

(defun put-octets (buf octets &key (start 0) (end (length octets)))
  ;; One block copy rather than a VECTOR-PUSH-EXTEND per octet: payloads are
  ;; most of what the broker encodes, often under its lock.
  (let* ((fill (fill-pointer buf))
         (new-fill (+ fill (- end start))))
    (when (> new-fill (array-dimension buf 0))
      (adjust-array buf (max new-fill (* 2 (array-dimension buf 0)))))
    (setf (fill-pointer buf) new-fill)
    (sb-kernel:with-array-data ((data buf) (offset) (data-end))
      (declare (ignore data-end))
      (typecase octets
        (octets
         (replace (the octets data) octets :start1 (+ offset fill) :start2 start :end2 end))
        ((array octet (*))              ; another output buffer
         (sb-kernel:with-array-data ((source octets) (source-offset) (source-end))
           (declare (ignore source-end))
           (replace (the octets data) (the octets source)
                    :start1 (+ offset fill)
                    :start2 (+ source-offset start) :end2 (+ source-offset end))))
        (t
         (replace data octets :start1 (+ offset fill) :start2 start :end2 end)))))
  buf)

(defun put-binary (buf octets)
  "Two-byte length followed by OCTETS (Binary Data, 1.5.6)."
  (let ((len (length octets)))
    (when (> len 65535)
      (error 'mqtt-error :message "binary data exceeds 65535 octets"))
    (put-u16 buf len)
    (put-octets buf octets)))

(defun put-string (buf string)
  "UTF-8 Encoded String (1.5.4)."
  (let ((octets (utf8-encode string :allow-nul nil)))
    (when (> (length octets) 65535)
      (error 'mqtt-error :message "UTF-8 string exceeds 65535 octets"))
    (put-u16 buf (length octets))
    (put-octets buf octets)))

(defun put-string-pair (buf pair)
  (put-string buf (car pair))
  (put-string buf (cdr pair)))

;;; Input buffers: an octet vector with a cursor and a limit.

(defstruct (ibuf (:constructor make-ibuf (data &key (pos 0) (end (length data)))))
  (data +empty-octets+ :type octets)
  (pos 0 :type fixnum)
  (end 0 :type fixnum))

(declaim (inline ibuf-remaining))
(defun ibuf-remaining (ib)
  (- (ibuf-end ib) (ibuf-pos ib)))

(defun need (ib n what)
  (when (> n (ibuf-remaining ib))
    (malformed "packet truncated while reading ~a" what)))

(defun get-u8 (ib &optional (what "byte"))
  (need ib 1 what)
  (prog1 (aref (ibuf-data ib) (ibuf-pos ib))
    (incf (ibuf-pos ib))))

(defun get-u16 (ib &optional (what "two byte integer"))
  (need ib 2 what)
  (let* ((d (ibuf-data ib)) (p (ibuf-pos ib)))
    (incf (ibuf-pos ib) 2)
    (logior (ash (aref d p) 8) (aref d (+ p 1)))))

(defun get-u32 (ib &optional (what "four byte integer"))
  (need ib 4 what)
  (let* ((d (ibuf-data ib)) (p (ibuf-pos ib)))
    (incf (ibuf-pos ib) 4)
    (logior (ash (aref d p) 24) (ash (aref d (+ p 1)) 16)
            (ash (aref d (+ p 2)) 8) (aref d (+ p 3)))))

(defun get-varint (ib &optional (what "variable byte integer"))
  (let ((value 0) (shift 0))
    (dotimes (i 4 (malformed "~a is longer than four bytes" what))
      (let ((b (get-u8 ib what)))
        (setf value (logior value (ash (logand b #x7F) shift)))
        (incf shift 7)
        (when (zerop (logand b #x80))
          (return value))))))

(defun get-octets (ib n &optional (what "data"))
  (need ib n what)
  (let ((v (make-octets n)))
    (replace v (ibuf-data ib) :start2 (ibuf-pos ib))
    (incf (ibuf-pos ib) n)
    v))

(defun get-binary (ib &optional (what "binary data"))
  (get-octets ib (get-u16 ib what) what))

(defun get-string (ib &optional (what "UTF-8 string"))
  (let ((len (get-u16 ib what)))
    (need ib len what)
    (prog1 (utf8-decode (ibuf-data ib) :start (ibuf-pos ib) :end (+ (ibuf-pos ib) len)
                                       :allow-nul nil)
      (incf (ibuf-pos ib) len))))

(defun get-string-pair (ib)
  (let* ((k (get-string ib "string pair name"))
         (v (get-string ib "string pair value")))
    (cons k v)))

(defun get-rest (ib)
  (get-octets ib (ibuf-remaining ib)))

;;; Reading a variable byte integer directly from a binary stream.

(defun read-varint-from-stream (stream)
  "Returns the integer, or NIL on EOF before the first byte."
  (let ((value 0) (shift 0))
    (dotimes (i 4 (malformed "remaining length is longer than four bytes"))
      (let ((b (read-byte stream nil nil)))
        (unless b
          (error 'connection-lost :message "end of stream inside fixed header"))
        (setf value (logior value (ash (logand b #x7F) shift)))
        (incf shift 7)
        (when (zerop (logand b #x80))
          (return value))))))
