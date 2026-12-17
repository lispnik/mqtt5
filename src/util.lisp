;;;; util.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5)

(deftype octet () '(unsigned-byte 8))
(deftype octets () '(simple-array (unsigned-byte 8) (*)))

(defun make-octets (n &key (initial-element 0))
  (make-array n :element-type 'octet :initial-element initial-element))

(defun ensure-octets (seq)
  "Return SEQ as a simple octet vector, copying only when necessary."
  (if (typep seq 'octets)
      seq
      (coerce seq 'octets)))

(defparameter +empty-octets+ (make-octets 0))

;;; Monotonic time in seconds (real).

(defun now ()
  (/ (get-internal-real-time) internal-time-units-per-second))

(eval-when (:compile-toplevel :load-toplevel :execute)
  (defun split-declarations (body)
    "Split BODY into its leading DECLARE forms and the rest, for WITH- macros
whose body should accept declarations as LET's does."
    (let ((decls (loop while (and (consp (first body)) (eq (first (first body)) 'declare))
                       collect (pop body))))
      (values decls body))))

;;; Logging. *LOG-FUNCTION* is NIL (silent) or a function of
;;; (LEVEL FORMAT-CONTROL &REST ARGS), LEVEL one of :DEBUG :INFO :WARN :ERROR.

(defvar *log-function* nil
  "NIL, or a function of (LEVEL FORMAT-CONTROL &REST ARGS) that the client and
broker call to log, LEVEL being one of :DEBUG :INFO :WARN :ERROR. They log from
their own threads, which do not see a LET binding of this variable: set it
with SETF.")

(defun log-event (level control &rest args)
  (let ((fn *log-function*))
    (when fn
      (ignore-errors (apply fn level control args)))))

;;; Random identifiers.

(defvar *id-random-state* (make-random-state t))
(defvar *id-random-lock* (bt:make-lock "mqtt5 random"))

(defun random-hex (nchars)
  (bt:with-lock-held (*id-random-lock*)
    (let ((s (make-string nchars)))
      (dotimes (i nchars s)
        (setf (char s i) (char "0123456789abcdef" (random 16 *id-random-state*)))))))

(defun random-octets (n)
  (bt:with-lock-held (*id-random-lock*)
    (let ((v (make-octets n)))
      (dotimes (i n v)
        (setf (aref v i) (random 256 *id-random-state*))))))

;;; A FIFO mailbox for handing work between threads.

(defstruct (mailbox (:constructor %make-mailbox))
  (lock (bt:make-lock "mqtt5 mailbox"))
  (cv (bt:make-condition-variable))
  (head nil)
  (tail nil)
  (count 0 :type fixnum)
  ;; Threads waiting in MAILBOX-GET. A put wakes one only if there is one: a
  ;; consumer that is busy finds the item when it next looks, and the
  ;; notification would be a wasted system call per item. Updated
  ;; atomically: a wait that unwinds may not hold the lock.
  (waiting 0 :type sb-ext:word))

(defun make-mailbox () (%make-mailbox))

(defun mailbox-put (mailbox item)
  (bt:with-lock-held ((mailbox-lock mailbox))
    (let ((cell (list item)))
      (if (mailbox-tail mailbox)
          (setf (cdr (mailbox-tail mailbox)) cell)
          (setf (mailbox-head mailbox) cell))
      (setf (mailbox-tail mailbox) cell)
      (incf (mailbox-count mailbox)))
    (when (plusp (mailbox-waiting mailbox))
      (bt:condition-notify (mailbox-cv mailbox))))
  item)

(defun mailbox-get (mailbox &key timeout)
  "Remove and return the oldest item. Second value is T if an item was
returned, NIL if TIMEOUT (seconds) elapsed first. TIMEOUT NIL waits forever."
  (let ((deadline (and timeout (+ (now) timeout))))
    (bt:with-lock-held ((mailbox-lock mailbox))
      (loop
        (let ((head (mailbox-head mailbox)))
          (when head
            (setf (mailbox-head mailbox) (cdr head))
            (unless (cdr head) (setf (mailbox-tail mailbox) nil))
            (decf (mailbox-count mailbox))
            (return (values (car head) t))))
        (let ((remaining (and deadline (- deadline (now)))))
          (when (and remaining (<= remaining 0))
            (return (values nil nil)))
          (sb-ext:atomic-incf (mailbox-waiting mailbox))
          (unwind-protect
               (if remaining
                   (bt:condition-wait (mailbox-cv mailbox) (mailbox-lock mailbox)
                                      :timeout remaining)
                   (bt:condition-wait (mailbox-cv mailbox) (mailbox-lock mailbox)))
            (sb-ext:atomic-decf (mailbox-waiting mailbox))))))))

(defun mailbox-drain (mailbox)
  "Remove and return all queued items, oldest first."
  (bt:with-lock-held ((mailbox-lock mailbox))
    (prog1 (mailbox-head mailbox)
      (setf (mailbox-head mailbox) nil
            (mailbox-tail mailbox) nil
            (mailbox-count mailbox) 0))))

;;; Simple FIFO queue (not synchronized).

(defstruct (fifo (:constructor make-fifo))
  (head nil)
  (tail nil)
  (count 0 :type fixnum))

(defun fifo-push (fifo item)
  (let ((cell (list item)))
    (if (fifo-tail fifo)
        (setf (cdr (fifo-tail fifo)) cell)
        (setf (fifo-head fifo) cell))
    (setf (fifo-tail fifo) cell)
    (incf (fifo-count fifo))
    item))

(defun fifo-pop (fifo)
  (let ((head (fifo-head fifo)))
    (when head
      (setf (fifo-head fifo) (cdr head))
      (unless (cdr head) (setf (fifo-tail fifo) nil))
      (decf (fifo-count fifo))
      (values (car head) t))))

(defun fifo-empty-p (fifo)
  (null (fifo-head fifo)))

(defun fifo-clear (fifo)
  (prog1 (fifo-head fifo)
    (setf (fifo-head fifo) nil (fifo-tail fifo) nil (fifo-count fifo) 0)))

;;; Threads

(defun cv-broadcast (cv)
  "Wake every thread waiting on CV. The bordeaux-threads classic API only has
CONDITION-NOTIFY; elsewhere waiters must use bounded waits, which all waits
in this library do."
  #+sbcl (sb-thread:condition-broadcast cv)
  #-sbcl (bt:condition-notify cv))

(defun spawn (name fn)
  (bt:make-thread fn :name name))

(defun join-quietly (thread &optional (timeout 5))
  "Join THREAD unless it is the current thread. Gives up after TIMEOUT seconds."
  (when (and thread (not (eq thread (bt:current-thread))))
    (let ((deadline (+ (now) timeout)))
      (loop while (and (bt:thread-alive-p thread) (< (now) deadline))
            do (sleep 0.01))
      (if (bt:thread-alive-p thread)
          (log-event :warn "thread ~a did not exit" (bt:thread-name thread))
          (ignore-errors (bt:join-thread thread))))))

(defmacro with-timeout-watchdog ((seconds on-timeout) &body body)
  "Run BODY; if it has not finished after SECONDS, call ON-TIMEOUT (a function
of no arguments) from another thread. ON-TIMEOUT is expected to make BODY
return, typically by shutting down the socket it is blocked on."
  (let ((done (gensym "DONE")) (lock (gensym "LOCK")) (cv (gensym "CV"))
        (thread (gensym "THREAD")) (secs (gensym "SECS")) (fn (gensym "FN")))
    `(let* ((,secs ,seconds)
            (,fn ,on-timeout)
            (,done nil)
            (,lock (bt:make-lock))
            (,cv (bt:make-condition-variable))
            (,thread
              (when ,secs
                (spawn "mqtt5 watchdog"
                       (lambda ()
                         (let ((deadline (+ (now) ,secs)) (fire nil))
                           (bt:with-lock-held (,lock)
                             (loop
                               (when ,done (return))
                               (let ((remaining (- deadline (now))))
                                 (when (<= remaining 0) (setf fire t) (return))
                                 (bt:condition-wait ,cv ,lock :timeout remaining))))
                           (when fire (ignore-errors (funcall ,fn)))))))))
       (unwind-protect (progn ,@body)
         (bt:with-lock-held (,lock)
           (setf ,done t)
           (bt:condition-notify ,cv))
         (when ,thread (ignore-errors (bt:join-thread ,thread)))))))

(defun plist-remove (plist &rest keys)
  (loop for (k v) on plist by #'cddr
        unless (member k keys) append (list k v)))
