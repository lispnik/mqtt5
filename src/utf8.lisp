;;;; utf8.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Strict UTF-8, as MQTT section 1.5.4 requires: well-formed per RFC 3629
;;;; (no overlong forms, no surrogates, nothing above U+10FFFF) and, for MQTT
;;;; strings, no U+0000.

(in-package #:mqtt5)

(defun utf8-length (string)
  (let ((n 0))
    (declare (fixnum n))
    (loop for ch across string
          for c = (char-code ch)
          do (incf n (cond ((< c #x80) 1)
                           ((< c #x800) 2)
                           ((< c #x10000) 3)
                           (t 4))))
    n))

(defun utf8-encode (string &key (allow-nul t))
  "Encode STRING as UTF-8 octets. Signals MQTT-ERROR for code points that
cannot appear in well-formed UTF-8 (surrogates), and for U+0000 unless
ALLOW-NUL."
  (let ((out (make-octets (utf8-length string)))
        (i 0))
    (declare (fixnum i))
    (loop for ch across string
          for c = (char-code ch)
          do (cond
               ((and (zerop c) (not allow-nul))
                (error 'mqtt-error :message "MQTT strings may not contain U+0000"))
               ((<= #xD800 c #xDFFF)
                (error 'mqtt-error
                       :message (format nil "surrogate code point U+~4,'0X is not encodable" c)))
               ((< c #x80)
                (setf (aref out i) c) (incf i))
               ((< c #x800)
                (setf (aref out i) (logior #xC0 (ash c -6))
                      (aref out (+ i 1)) (logior #x80 (logand c #x3F)))
                (incf i 2))
               ((< c #x10000)
                (setf (aref out i) (logior #xE0 (ash c -12))
                      (aref out (+ i 1)) (logior #x80 (logand (ash c -6) #x3F))
                      (aref out (+ i 2)) (logior #x80 (logand c #x3F)))
                (incf i 3))
               (t
                (setf (aref out i) (logior #xF0 (ash c -18))
                      (aref out (+ i 1)) (logior #x80 (logand (ash c -12) #x3F))
                      (aref out (+ i 2)) (logior #x80 (logand (ash c -6) #x3F))
                      (aref out (+ i 3)) (logior #x80 (logand c #x3F)))
                (incf i 4))))
    out))

(defun utf8-maximal-subpart (octets i end)
  "The length of the maximal subpart of the ill-formed sequence at OCTETS[I]:
the lead byte plus the continuation bytes that could still begin a well-formed
sequence, by the ranges of Unicode Table 3-7. At least 1."
  (let* ((b (aref octets i))
         (length (cond ((<= #xC2 b #xDF) 2)
                       ((<= #xE0 b #xEF) 3)
                       ((<= #xF0 b #xF4) 4)
                       (t 1)))
         ;; The second byte's range is narrower after these lead bytes, which
         ;; rules out overlong forms, surrogates and code points past U+10FFFF.
         (low (case b (#xE0 #xA0) (#xF0 #x90) (t #x80)))
         (high (case b (#xED #x9F) (#xF4 #x8F) (t #xBF)))
         (k 1))
    (loop while (and (< k length)
                     (< (+ i k) end)
                     (let ((c (aref octets (+ i k))))
                       (if (= k 1) (<= low c high) (<= #x80 c #xBF))))
          do (incf k))
    k))

(defun utf8-decode (octets &key (start 0) (end (length octets)) (allow-nul t)
                                (error-function #'malformed) replacement)
  "Decode UTF-8 OCTETS[START,END) strictly. Invalid input calls ERROR-FUNCTION
with a format control and arguments (by default signalling MALFORMED-PACKET),
unless REPLACEMENT is a character: then each maximal subpart of an invalid
sequence decodes as one REPLACEMENT, as Unicode recommends (chapter 3, U+FFFD
substitution of maximal subparts)."
  (let ((out (make-string (- end start)))
        (n 0)
        (i start))
    (declare (fixnum n i))
    (labels ((bad (why)
               (if replacement
                   (throw 'invalid-sequence nil)
                   (funcall error-function "invalid UTF-8: ~a" why)))
             (cont (k)
               (let ((b (if (< k end) (aref octets k) 0)))
                 (if (= (logand b #xC0) #x80)
                     (logand b #x3F)
                     (bad "bad continuation byte")))))
      (loop while (< i end)
            do (unless (catch 'invalid-sequence
                         (let ((b (aref octets i))
                               (c 0))
                           (cond
                             ((< b #x80)
                              (setf c b) (incf i))
                             ((< b #xC2) (bad "unexpected or overlong lead byte"))
                             ((< b #xE0)
                              (when (> (+ i 2) end) (bad "truncated sequence"))
                              (setf c (logior (ash (logand b #x1F) 6) (cont (+ i 1))))
                              (incf i 2))
                             ((< b #xF0)
                              (when (> (+ i 3) end) (bad "truncated sequence"))
                              (setf c (logior (ash (logand b #x0F) 12)
                                              (ash (cont (+ i 1)) 6)
                                              (cont (+ i 2))))
                              (when (< c #x800) (bad "overlong sequence"))
                              (when (<= #xD800 c #xDFFF) (bad "surrogate code point"))
                              (incf i 3))
                             ((< b #xF5)
                              (when (> (+ i 4) end) (bad "truncated sequence"))
                              (setf c (logior (ash (logand b #x07) 18)
                                              (ash (cont (+ i 1)) 12)
                                              (ash (cont (+ i 2)) 6)
                                              (cont (+ i 3))))
                              (when (< c #x10000) (bad "overlong sequence"))
                              (when (> c #x10FFFF) (bad "code point above U+10FFFF"))
                              (incf i 4))
                             (t (bad "invalid lead byte")))
                           (when (and (zerop c) (not allow-nul))
                             (funcall error-function "MQTT string contains U+0000"))
                           (setf (char out n) (code-char c))
                           (incf n)
                           t))
                 ;; Invalid sequence with a REPLACEMENT: replace its maximal
                 ;; subpart and resynchronize after it.
                 (setf (char out n) replacement)
                 (incf n)
                 (incf i (utf8-maximal-subpart octets i end)))))
    (if (= n (length out))
        out
        (subseq out 0 n))))
