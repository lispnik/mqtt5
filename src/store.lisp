;;;; store.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Stores: where a broker keeps its sessions and retained messages, and a
;;;; client its session state, across restarts. A store holds opaque records
;;;; (octet vectors) that persistence.lisp encodes; it knows nothing about
;;;; MQTT.
;;;;
;;;; Records are appended while the broker's (or client's) lock is held, so
;;;; appending must not do I/O. Each append returns a log sequence number
;;;; (LSN), and STORE-WAIT blocks until the record with that LSN is durable.
;;;; The broker sends nothing to a client until the records appended before
;;;; it are durable, so a PUBACK never acknowledges a message a crash could
;;;; lose.
;;;;
;;;; FILE-STORE keeps a snapshot and an append-only log in a directory. Its
;;;; own thread writes the log, so many appends share one fsync (group
;;;; commit). When the log grows the broker writes a new snapshot of its
;;;; state, after which the old files are deleted.

(in-package #:mqtt5)

;;; ------------------------------------------------------------------
;;; Protocol

(defclass store ()
  ()
  (:documentation "Where a broker or client keeps its state across restarts.
See MAKE-FILE-STORE and MAKE-MEMORY-STORE. A new kind of store subclasses
STORE and implements at least STORE-OPEN, STORE-APPEND, STORE-REPLACE and
STORE-CLOSE; the other generic functions have defaults suitable for a store
whose STORE-APPEND is durable when it returns."))

(defgeneric store-open (store)
  (:documentation "Claim STORE for one broker and return its records, oldest
first, as a list of octet vectors."))

(defgeneric store-start (store on-error)
  (:documentation "Begin accepting appends, after the broker has loaded the
records and replaced them with a snapshot. ON-ERROR is called with a condition
if the store fails."))

(defgeneric store-append (store record)
  (:documentation "Queue RECORD, an octet vector. Returns its LSN. Does no
I/O; called with the broker lock held."))

(defgeneric store-pending-lsn (store)
  (:documentation "The LSN of the last record appended if it is not yet
durable, else NIL."))

(defgeneric store-wait (store lsn)
  (:documentation "Block until the record with LSN is durable. Returns NIL if
the store failed (or closed) first."))

(defgeneric store-replace (store records)
  (:documentation "Make RECORDS the store's new contents: the whole state,
replacing everything appended so far. RECORDS is a list of octet vectors, or a
function of no arguments returning one, which the store may call later and on
another thread (the broker passes a function so that encoding happens outside
its lock). Records appended afterwards follow them."))

(defun snapshot-list (records)
  (if (functionp records) (funcall records) records))

(defgeneric store-compact-wanted-p (store)
  (:documentation "True if the broker should call STORE-REPLACE with a
snapshot to bound the store's size."))

(defgeneric store-failed (store)
  (:documentation "The condition the store failed with, or NIL."))

(defgeneric store-close (store)
  (:documentation "Make everything appended durable and release the store."))

(defmethod store-start ((store store) on-error)
  (declare (ignore on-error))
  nil)

(defmethod store-pending-lsn ((store store)) nil)

(defmethod store-wait ((store store) lsn)
  (declare (ignore lsn))
  t)

(defmethod store-compact-wanted-p ((store store)) nil)

(defmethod store-failed ((store store)) nil)

;;; ------------------------------------------------------------------
;;; Encoding helpers for records (persistence.lisp, client-persistence.lisp)

(defun put-uint (buf n)
  "An unsigned integer of any size, seven bits per byte, low bits first."
  (loop
    (let ((b (logand n #x7F)))
      (setf n (ash n -7))
      (if (plusp n)
          (put-u8 buf (logior b #x80))
          (return (put-u8 buf b))))))

(defun get-uint (ib)
  (let ((value 0) (shift 0))
    (loop
      (when (> shift 63) (malformed "store integer too long"))
      (let ((b (get-u8 ib "store integer")))
        (setf value (logior value (ash (logand b #x7F) shift)))
        (incf shift 7)
        (when (< b #x80) (return value))))))

(defun put-blob (buf octets)
  (put-uint buf (length octets))
  (let* ((start (fill-pointer buf))
         (end (+ start (length octets))))
    (when (< (array-dimension buf 0) end)
      (setf buf (adjust-array buf (max end (* 2 (array-dimension buf 0))))))
    (setf (fill-pointer buf) end)
    (replace buf octets :start1 start)
    buf))

(defun get-blob (ib)
  (get-octets ib (get-uint ib) "store data"))

(defun put-opt-string (buf string)
  (if string
      (progn (put-u8 buf 1) (put-string buf string))
      (put-u8 buf 0)))

(defun get-opt-string (ib)
  (if (zerop (get-u8 ib)) nil (get-string ib)))

(defun put-time (buf mono)
  "A monotonic time as a universal time, 0 for NIL."
  (put-uint buf (if mono (max 1 (+ (get-universal-time) (round (- mono (now))))) 0)))

(defun get-time (ib)
  "A universal time as a monotonic time, NIL for 0."
  (let ((u (get-uint ib)))
    (if (zerop u) nil (+ (now) (- u (get-universal-time))))))

(defmacro record ((buf type) &body body)
  `(let ((,buf (make-obuf 64)))
     (put-u8 ,buf ,type)
     ,@body
     (obuf-octets ,buf)))

(defmacro record-case (type &body clauses)
  (let ((v (gensym)))
    `(let ((,v ,type))
       (cond ,@(loop for (constant . body) in clauses
                     collect `((eql ,v ,constant) ,@body))
             (t (malformed "unknown store record type ~d" ,v))))))

;;; ------------------------------------------------------------------
;;; Memory store: records in a vector. For tests, and for keeping state
;;; across STOP-BROKER and START-BROKER of brokers in one process.

(defclass memory-store (store)
  ((lock :initform (bt:make-lock "mqtt5 memory store") :reader memory-store-lock)
   (records :initform (make-array 0 :adjustable t :fill-pointer 0)
            :accessor memory-store-vector)
   (lsn :initform 0 :accessor memory-store-lsn)
   (base :initform 0 :accessor memory-store-base) ; records in the last snapshot
   (open :initform nil :accessor memory-store-open-p)))

(defun make-memory-store ()
  "A store that keeps records in memory. Pass the same store to a new broker
(or client) to start it with the state of a stopped one."
  (make-instance 'memory-store))

(defun memory-store-records (store)
  "The store's records, oldest first."
  (bt:with-lock-held ((memory-store-lock store))
    (coerce (memory-store-vector store) 'list)))

(defmethod store-open ((store memory-store))
  (bt:with-lock-held ((memory-store-lock store))
    (when (memory-store-open-p store)
      (error 'mqtt-error :message "the memory store is in use"))
    (setf (memory-store-open-p store) t)
    (coerce (memory-store-vector store) 'list)))

(defmethod store-append ((store memory-store) record)
  (bt:with-lock-held ((memory-store-lock store))
    (vector-push-extend record (memory-store-vector store))
    (incf (memory-store-lsn store))))

(defmethod store-replace ((store memory-store) records)
  (bt:with-lock-held ((memory-store-lock store))
    (let* ((records (snapshot-list records))
           (v (make-array (length records) :adjustable t :fill-pointer 0)))
      (dolist (r records) (vector-push-extend r v))
      (setf (memory-store-vector store) v
            (memory-store-base store) (length records)))))

(defmethod store-compact-wanted-p ((store memory-store))
  (bt:with-lock-held ((memory-store-lock store))
    (> (fill-pointer (memory-store-vector store))
       (max 1000 (* 2 (memory-store-base store))))))

(defmethod store-close ((store memory-store))
  (bt:with-lock-held ((memory-store-lock store))
    (setf (memory-store-open-p store) nil)))

;;; ------------------------------------------------------------------
;;; CRC-32 (IEEE 802.3), to detect torn and corrupt records.

(defun make-crc32-table ()
  (let ((table (make-array 256 :element-type '(unsigned-byte 32))))
    (dotimes (n 256 table)
      (let ((c n))
        (dotimes (k 8)
          (setf c (if (logbitp 0 c)
                      (logxor #xEDB88320 (ash c -1))
                      (ash c -1))))
        (setf (aref table n) c)))))

(defun crc32 (octets &key (start 0) (end (length octets)))
  (declare (type octets octets) (type fixnum start end) (optimize speed))
  (let ((table (load-time-value (make-crc32-table) t))
        (crc #xFFFFFFFF))
    (declare (type (simple-array (unsigned-byte 32) (256)) table)
             (type (unsigned-byte 32) crc))
    (loop for i of-type fixnum from start below end
          do (setf crc (logxor (aref table (logand (logxor crc (aref octets i)) #xFF))
                               (ash crc -8))))
    (logxor crc #xFFFFFFFF)))

;;; ------------------------------------------------------------------
;;; POSIX calls SBCL does not wrap: fsync, flock.

(defun errno-string ()
  (sb-int:strerror (sb-alien:get-errno)))

(defun fsync-fd (fd)
  "Flush FD to stable storage. On macOS fsync only reaches the drive's cache;
F_FULLFSYNC (51) flushes that too."
  #+darwin
  (when (zerop (sb-alien:alien-funcall
                (sb-alien:extern-alien "fcntl" (function sb-alien:int sb-alien:int
                                                         sb-alien:int sb-alien:int))
                fd 51 0))
    (return-from fsync-fd t))
  (unless (zerop (sb-alien:alien-funcall
                  (sb-alien:extern-alien "fsync" (function sb-alien:int sb-alien:int))
                  fd))
    (error 'mqtt-error :message (format nil "fsync failed: ~a" (errno-string))))
  t)

(defun fsync-stream (stream)
  (finish-output stream)
  (fsync-fd (sb-sys:fd-stream-fd stream)))

(defun fsync-directory (directory)
  (let ((fd (sb-unix:unix-open (sb-ext:native-namestring directory) sb-unix:o_rdonly 0)))
    (when fd
      (unwind-protect (fsync-fd fd)
        (sb-unix:unix-close fd)))))

(defun lock-file (path)
  "Open PATH and take an exclusive flock on it; the lock ends with the process,
so a crash never leaves the store locked. Returns the fd, or NIL if another
process or broker holds the lock."
  (let ((fd (sb-unix:unix-open (sb-ext:native-namestring path)
                               (logior sb-unix:o_rdwr sb-unix:o_creat) #o644)))
    (unless fd
      (error 'mqtt-error :message (format nil "cannot open ~a: ~a" path (errno-string))))
    ;; LOCK_EX (2) | LOCK_NB (4)
    (if (zerop (sb-alien:alien-funcall
                (sb-alien:extern-alien "flock" (function sb-alien:int sb-alien:int sb-alien:int))
                fd 6))
        fd
        (progn (sb-unix:unix-close fd) nil))))

;;; ------------------------------------------------------------------
;;; Record framing: u32 length, u32 CRC-32 of the body, body. Each file
;;; starts with a magic header.

(defparameter +store-magic+ (map 'octets #'char-code "MQTT5STORE1"))

(defun frame-record (body)
  (let* ((n (length body))
         (frame (make-octets (+ 8 n)))
         (crc (crc32 body)))
    (loop for i from 0 below 4
          do (setf (aref frame i) (ldb (byte 8 (* 8 (- 3 i))) n)
                   (aref frame (+ 4 i)) (ldb (byte 8 (* 8 (- 3 i))) crc)))
    (replace frame body :start1 8)
    frame))

(defun read-file-octets (path)
  (with-open-file (s path :element-type 'octet)
    (let ((v (make-octets (file-length s))))
      (let ((n (read-sequence v s)))
        (if (= n (length v)) v (subseq v 0 n))))))

(defun parse-record-file (octets)
  "The record bodies in OCTETS, and whether the file ended cleanly (no torn or
corrupt tail). Second value is the offset where parsing stopped."
  (let ((magic +store-magic+)
        (records '())
        (pos (length +store-magic+))
        (end (length octets)))
    (unless (and (>= end (length magic)) (not (mismatch magic octets :end2 (length magic))))
      (return-from parse-record-file (values nil 0)))
    (flet ((u32 (p) (logior (ash (aref octets p) 24) (ash (aref octets (+ p 1)) 16)
                            (ash (aref octets (+ p 2)) 8) (aref octets (+ p 3)))))
      (loop
        (when (= pos end) (return))
        (when (> (+ pos 8) end) (return))
        (let* ((n (u32 pos))
               (crc (u32 (+ pos 4)))
               (start (+ pos 8)))
          (when (> (+ start n) end) (return))
          (unless (= crc (crc32 octets :start start :end (+ start n))) (return))
          (push (subseq octets start (+ start n)) records)
          (setf pos (+ start n)))))
    (values (nreverse records) pos)))

;;; ------------------------------------------------------------------
;;; File store

(defclass file-store (store)
  ((directory :initarg :directory :reader file-store-directory)
   (sync :initarg :sync :reader file-store-sync)
   (sync-interval :initarg :sync-interval :reader file-store-sync-interval)
   (compact-size :initarg :compact-size :reader file-store-compact-size)
   (lock :initform (bt:make-lock "mqtt5 file store") :reader fs-lock)
   (cv :initform (bt:make-condition-variable) :reader fs-cv)
   ;; Framed records and (:replace . records) markers, newest first.
   (queue :initform '() :accessor fs-queue)
   (appended :initform 0 :accessor fs-appended)    ; LSN of the last record queued
   (done :initform 0 :accessor fs-done)            ; LSN durable (or written, see SYNC)
   (failed :initform nil :accessor fs-failed)
   (state :initform :closed :accessor fs-state)    ; :closed :loaded :running :closing
   (thread :initform nil :accessor fs-thread)
   (on-error :initform nil :accessor fs-on-error)
   (generation :initform 0 :accessor fs-generation)
   (log :initform nil :accessor fs-log)
   (log-size :initform 0 :accessor fs-log-size)
   (snapshot-size :initform 0 :accessor fs-snapshot-size)
   (replace-pending :initform nil :accessor fs-replace-pending)
   (dirty :initform nil :accessor fs-dirty)        ; written but not fsynced
   (synced-at :initform 0 :accessor fs-synced-at)
   (lock-fd :initform nil :accessor fs-lock-fd)))

(defun directory-pathname (designator)
  (let ((p (pathname designator)))
    (if (or (pathname-name p) (pathname-type p))
        (make-pathname :directory (append (or (pathname-directory p) '(:relative))
                                          (list (file-namestring p)))
                       :name nil :type nil :version nil :defaults p)
        p)))

(defun make-file-store (directory &key (sync :ack) (sync-interval 1)
                                       (compact-size (* 64 1024 1024)))
  "A store in DIRECTORY (created if missing), holding a snapshot and a log.
A directory holds the state of one broker or one client.

SYNC says when acknowledgements wait for the disk:
  :ACK       QoS 1/2 acknowledgements are sent only after the records are
             fsynced, so an acknowledged message survives a crash or power
             loss. Concurrent writes share one fsync. (Default.)
  :INTERVAL  Acknowledgements wait for the write to the operating system;
             fsync runs every SYNC-INTERVAL seconds. A power loss can lose
             that long's acknowledged messages; a broker crash cannot.
  :NONE      As :INTERVAL but fsync only on close.
COMPACT-SIZE  Log size in bytes beyond which (and beyond twice the snapshot)
             the broker writes a new snapshot and starts a new log."
  (check-type sync (member :ack :interval :none))
  (make-instance 'file-store :directory (directory-pathname directory)
                             :sync sync :sync-interval sync-interval
                             :compact-size compact-size))

(defmethod print-object ((store file-store) stream)
  (print-unreadable-object (store stream :type t :identity t)
    (format stream "~a" (file-store-directory store))))

(defun store-file (store kind generation &optional tmp)
  (merge-pathnames (make-pathname :name kind
                                  :type (format nil "~10,'0d~:[~;-tmp~]" generation tmp))
                   (file-store-directory store)))

(defun store-generations (store kind)
  "Generations of the complete files of KIND (\"snapshot\" or \"log\"), sorted."
  (sort (loop for p in (directory (merge-pathnames (make-pathname :name kind :type :wild)
                                                   (file-store-directory store)))
              for g = (ignore-errors (parse-integer (pathname-type p)))
              when g collect g)
        #'<))

(defmethod store-open ((store file-store))
  (let ((dir (file-store-directory store)))
    (ensure-directories-exist dir)
    (let ((fd (lock-file (merge-pathnames "lock" dir))))
      (unless fd
        (error 'mqtt-error :message (format nil "store ~a is in use" dir)))
      (setf (fs-lock-fd store) fd))
    (handler-bind ((error (lambda (e)
                            (declare (ignore e))
                            (sb-unix:unix-close (fs-lock-fd store))
                            (setf (fs-lock-fd store) nil))))
      ;; Leftovers of a snapshot interrupted before its rename.
      (dolist (p (directory (merge-pathnames (make-pathname :name :wild :type :wild) dir)))
        (let ((type (pathname-type p)))
          (when (and type (search "-tmp" type))
            (delete-file p))))
      (let* ((g (or (car (last (store-generations store "snapshot"))) 0))
             (records '()))
        (when (plusp g)
          (multiple-value-bind (recs pos) (parse-record-file
                                           (read-file-octets (store-file store "snapshot" g)))
            (let ((size (with-open-file (s (store-file store "snapshot" g) :element-type 'octet)
                          (file-length s))))
              (unless (= pos size)
                (error 'mqtt-error
                       :message (format nil "store snapshot ~a is corrupt at byte ~d"
                                        (store-file store "snapshot" g) pos)))
              (setf records recs
                    (fs-snapshot-size store) size))))
        (let ((log (store-file store "log" g)))
          (when (probe-file log)
            (let ((octets (read-file-octets log)))
              (multiple-value-bind (recs pos) (parse-record-file octets)
                (when (< pos (length octets))
                  (log-event :warn "store log ~a: ignoring ~d bytes after the last whole record"
                             log (- (length octets) pos)))
                (setf records (append records recs))))))
        (setf (fs-generation store) g
              (fs-failed store) nil
              (fs-state store) :loaded)
        records))))

(defun open-log (store generation)
  (let ((s (open (store-file store "log" generation) :direction :output :element-type 'octet
                                                     :if-exists :supersede
                                                     :if-does-not-exist :create)))
    (write-sequence +store-magic+ s)
    (fsync-stream s)
    (setf (fs-log store) s
          (fs-log-size store) (length +store-magic+))
    s))

(defun write-snapshot (store records)
  "Write RECORDS (unframed, or a function returning them) as the next
generation's snapshot, start its log, and delete the files of earlier
generations. Store thread, or startup."
  (let* ((records (snapshot-list records))
         (old (fs-generation store))
         (g (1+ old))
         (dir (file-store-directory store))
         (tmp (store-file store "snapshot" g t))
         (size 0))
    (with-open-file (s tmp :direction :output :element-type 'octet
                           :if-exists :supersede :if-does-not-exist :create)
      (write-sequence +store-magic+ s)
      (dolist (r records)
        (write-sequence (frame-record r) s))
      (fsync-stream s)
      (setf size (file-length s)))
    (rename-file tmp (store-file store "snapshot" g))
    (when (fs-log store)
      (close (fs-log store))
      (setf (fs-log store) nil))
    (open-log store g)
    (fsync-directory dir)
    (setf (fs-generation store) g
          (fs-snapshot-size store) size)
    (dolist (kind '("snapshot" "log"))
      (dolist (n (store-generations store kind))
        (when (< n g)
          (delete-file (store-file store kind n)))))))

(defmethod store-replace ((store file-store) records)
  (if (eq (fs-state store) :running)
      (bt:with-lock-held ((fs-lock store))
        (setf (fs-replace-pending store) t)
        (push (cons :replace records) (fs-queue store))
        (bt:condition-notify (fs-cv store)))
      (write-snapshot store records)))

(defmethod store-start ((store file-store) on-error)
  (setf (fs-on-error store) on-error
        (fs-synced-at store) (now)
        (fs-state store) :running
        (fs-thread store) (spawn "mqtt5 file store" (lambda () (file-store-loop store)))))

(defmethod store-append ((store file-store) record)
  (bt:with-lock-held ((fs-lock store))
    (if (or (fs-failed store) (not (eq (fs-state store) :running)))
        (fs-done store)
        (progn
          (push (frame-record record) (fs-queue store))
          (bt:condition-notify (fs-cv store))
          (incf (fs-appended store))))))

(defmethod store-pending-lsn ((store file-store))
  (let ((appended (fs-appended store)))
    (and (> appended (fs-done store)) appended)))

(defmethod store-wait ((store file-store) lsn)
  (bt:with-lock-held ((fs-lock store))
    (loop
      (cond ((>= (fs-done store) lsn) (return t))
            ((or (fs-failed store) (eq (fs-state store) :closed)) (return nil)))
      (bt:condition-wait (fs-cv store) (fs-lock store) :timeout 1))))

(defmethod store-compact-wanted-p ((store file-store))
  (and (eq (fs-state store) :running)
       (not (fs-failed store))
       (not (fs-replace-pending store))
       (> (fs-log-size store)
          (max (file-store-compact-size store) (* 2 (fs-snapshot-size store))))))

(defmethod store-failed ((store file-store)) (fs-failed store))

(defun file-store-fail (store condition)
  (let ((first nil))
    (bt:with-lock-held ((fs-lock store))
      (unless (fs-failed store)
        (setf (fs-failed store) condition
              (fs-queue store) '()
              first t))
      (cv-broadcast (fs-cv store)))
    (when first
      (log-event :error "store ~a failed: ~a" (file-store-directory store) condition)
      (let ((fn (fs-on-error store)))
        (when fn
          (handler-case (funcall fn condition)
            (error (e) (log-event :error "store error hook: ~a" e))))))))

(defun file-store-loop (store)
  (loop
    (let ((items '()) (target 0) (closing nil))
      (bt:with-lock-held ((fs-lock store))
        (loop while (and (null (fs-queue store))
                         (eq (fs-state store) :running)
                         (not (and (fs-dirty store)
                                   (eq (file-store-sync store) :interval)
                                   (>= (- (now) (fs-synced-at store))
                                       (file-store-sync-interval store)))))
              do (bt:condition-wait (fs-cv store) (fs-lock store)
                                    :timeout (if (fs-dirty store)
                                                 (file-store-sync-interval store)
                                                 1)))
        (setf items (nreverse (fs-queue store))
              (fs-queue store) '()
              target (fs-appended store)
              closing (not (eq (fs-state store) :running))))
      (unless (fs-failed store)
        (handler-case
            (let ((log (fs-log store)))
              (dolist (item items)
                (if (consp item)
                    (progn (finish-output log)
                           (write-snapshot store (cdr item))
                           (setf log (fs-log store)
                                 (fs-replace-pending store) nil))
                    (progn (write-sequence item log)
                           (incf (fs-log-size store) (length item))
                           (setf (fs-dirty store) t))))
              (when items (finish-output log))
              (when (and (fs-dirty store)
                         (or closing
                             (eq (file-store-sync store) :ack)
                             (and (eq (file-store-sync store) :interval)
                                  (>= (- (now) (fs-synced-at store))
                                      (file-store-sync-interval store)))))
                (fsync-stream log)
                (setf (fs-dirty store) nil
                      (fs-synced-at store) (now))))
          (error (e) (file-store-fail store e))))
      (bt:with-lock-held ((fs-lock store))
        (unless (fs-failed store)
          (setf (fs-done store) (max (fs-done store) target)))
        (cv-broadcast (fs-cv store)))
      (when closing (return)))))

(defmethod store-close ((store file-store))
  (when (eq (fs-state store) :running)
    (bt:with-lock-held ((fs-lock store))
      (setf (fs-state store) :closing)
      (bt:condition-notify (fs-cv store)))
    (join-quietly (fs-thread store) 30))
  (bt:with-lock-held ((fs-lock store))
    (setf (fs-state store) :closed)
    (cv-broadcast (fs-cv store)))
  (when (fs-log store)
    (ignore-errors (close (fs-log store)))
    (setf (fs-log store) nil))
  (when (fs-lock-fd store)
    (sb-unix:unix-close (fs-lock-fd store))
    (setf (fs-lock-fd store) nil))
  (setf (fs-thread store) nil
        (fs-queue store) '()
        (fs-replace-pending store) nil
        (fs-dirty store) nil)
  nil)
