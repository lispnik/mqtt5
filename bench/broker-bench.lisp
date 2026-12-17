;;;; broker-bench.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Broker benchmarks. Run from the repository root:
;;;;   sbcl --non-interactive --load bench/broker-bench.lisp
;;;; or `make bench`.
;;;;
;;;; Each scenario starts its own broker on a free local port. The load comes
;;;; from raw sockets in the same process rather than from the mqtt5 client,
;;;; so that the numbers are mostly the broker's: publishers patch a sequence
;;;; and send time into a pre-encoded PUBLISH, and subscribers parse just
;;;; enough of each packet to find them. Publishers keep a bounded number of
;;;; messages outstanding (sent but not yet received by every subscriber), so
;;;; the latencies are those of a loaded broker rather than of a growing
;;;; queue, and no QoS 0 message is dropped for a full send queue.
;;;;
;;;; Scenarios (BENCH_SCENARIOS, comma separated; default all):
;;;;   fan-in       BENCH_PUBLISHERS publishers -> 1 subscriber, QoS 0 and 1
;;;;   fan-out      1 publisher -> BENCH_SUBSCRIBERS subscribers, QoS 0 and 1
;;;;   connections  connect BENCH_CONNECTIONS clients: rate and memory each
;;;;   trie         BENCH_SUBSCRIPTIONS subscriptions (with wildcards) in the
;;;;                subscription trie: insert and match rates
;;;;   store        QoS 1 fan-in with a file store (fsync per group commit)
;;;;   route        the work one PUBLISH does under the broker lock (routing,
;;;;                queueing, encoding) for 1 and BENCH_SUBSCRIBERS
;;;;                subscribers, in one thread without sockets, timed by
;;;;                thread CPU time so that it is steady on a busy machine
;;;;
;;;; Other settings: BENCH_SECONDS (per throughput run, default 2),
;;;; BENCH_PAYLOAD (bytes, at least 16; default 64), BENCH_WINDOW (messages
;;;; each publisher keeps outstanding, default 32), BENCH_STORE_PUBLISHERS
;;;; (default 4), BENCH_PROFILE (flat or graph: profile each scenario with
;;;; sb-sprof and print the report).
;;;;
;;;; Throughput runs also report the process's CPU time and bytes consed per
;;;; delivered message, load generator included. They vary less than msgs/s
;;;; when the machine is busy with other work; still, compare medians of
;;;; several runs.

(require :sb-sprof)
(asdf:load-system "mqtt5")

(defpackage #:mqtt5/bench
  (:use #:cl)
  (:export #:run))

(in-package #:mqtt5/bench)

;;; ------------------------------------------------------------------
;;; Settings

(defun env-int (name default)
  (let ((v (uiop:getenv name)))
    (if (and v (plusp (length v))) (parse-integer v) default)))

(defun env-list (name)
  (let ((v (uiop:getenv name)))
    (and v (plusp (length v))
         (mapcar (lambda (s) (intern (string-upcase (string-trim " " s)) :keyword))
                 (uiop:split-string v :separator ",")))))

(defvar *seconds* (env-int "BENCH_SECONDS" 2))
(defvar *payload* (max 16 (env-int "BENCH_PAYLOAD" 64)))
(defvar *window* (env-int "BENCH_WINDOW" 32))
(defvar *publishers* (env-int "BENCH_PUBLISHERS" 8))
(defvar *subscribers* (env-int "BENCH_SUBSCRIBERS" 50))
(defvar *connections* (env-int "BENCH_CONNECTIONS" 1000))
(defvar *subscriptions* (env-int "BENCH_SUBSCRIPTIONS" 100000))
(defvar *store-publishers* (env-int "BENCH_STORE_PUBLISHERS" 4))
(defvar *profile* (let ((v (uiop:getenv "BENCH_PROFILE")))
                    (and v (plusp (length v)) (intern (string-upcase v) :keyword))))

;;; ------------------------------------------------------------------
;;; Time and statistics

(declaim (inline micros))
(defun micros ()
  ;; INTERNAL-TIME-UNITS-PER-SECOND is 1000000 on 64-bit SBCL.
  (get-internal-real-time))

(defun thread-cpu-micros ()
  "CPU time used by the calling thread."
  (multiple-value-bind (sec nsec)
      (sb-unix:clock-gettime #+darwin 16 #+linux 3) ; CLOCK_THREAD_CPUTIME_ID
    (+ (* sec 1000000) (floor nsec 1000))))

(defun percentile (sorted p)
  (if (zerop (length sorted))
      0
      (aref sorted (min (1- (length sorted))
                        (floor (* p (length sorted)))))))

(defun latency-summary (vectors)
  "p50 and p99 in microseconds over the samples in VECTORS."
  (let* ((n (reduce #'+ vectors :key #'length))
         (all (make-array n :element-type 'fixnum))
         (i 0))
    (dolist (v vectors)
      (replace all v :start1 i)
      (incf i (length v)))
    (setf all (sort all #'<))
    (values (percentile all 0.50) (percentile all 0.99))))

(defun memory-kb ()
  "The process's memory use: on macOS its physical footprint, which unlike
RSS counts memory compressed or swapped out under pressure; elsewhere RSS."
  #+darwin
  (sb-alien:with-alien ((info (array (sb-alien:unsigned 64) 32)))
    ;; proc_pid_rusage(pid, RUSAGE_INFO_V0, &info): ri_phys_footprint is
    ;; the 64-bit word after a 16-byte uuid and seven counters.
    (if (zerop (sb-alien:alien-funcall
                (sb-alien:extern-alien "proc_pid_rusage"
                                       (function sb-alien:int sb-alien:int sb-alien:int
                                                 (* (array (sb-alien:unsigned 64) 32))))
                (sb-unix:unix-getpid) 0 (sb-alien:addr info)))
        (floor (sb-alien:deref info 9) 1024)
        0))
  #-darwin
  (with-open-file (in "/proc/self/status" :if-does-not-exist nil)
    (or (and in
             (loop for line = (read-line in nil)
                   while line
                   when (and (> (length line) 6) (string= "VmRSS:" line :end2 6))
                     return (parse-integer line :start 6 :junk-allowed t)))
        0)))

(defun dynamic-kb ()
  (sb-ext:gc :full t)
  (floor (sb-kernel:dynamic-usage) 1024))

(defun open-files-limit ()
  "The process's limit on open descriptors (the soft RLIMIT_NOFILE)."
  (sb-alien:alien-funcall (sb-alien:extern-alien "getdtablesize" (function sb-alien:int))))

;;; SBCL on macOS is built without poll(2): every wait on a descriptor uses
;;; select(2), which fails for descriptors from FD_SETSIZE (1024) up, so a
;;; process can only do stream I/O on its first 1024 descriptors. Clients and
;;; broker share this process, and each connection takes two.
(defparameter *descriptor-ceiling* #+darwin 1024 #-darwin nil)

(defun connection-capacity ()
  (let ((limit (open-files-limit)))
    (floor (- (if *descriptor-ceiling* (min limit *descriptor-ceiling*) limit) 64) 2)))

;;; The broker's flushes: every write to a client goes through one call of
;;; CALL-WITH-TRANSPORT-SEND, which ends with FINISH-OUTPUT.
(defvar *broker-flushes* (list 0))
(sb-int:encapsulate 'mqtt5::call-with-transport-send 'bench-count
                    (lambda (fn transport body)
                      (sb-ext:atomic-incf (car *broker-flushes*))
                      (funcall fn transport body)))

(defun report (name &rest fields)
  (format t "~&~32a~{ ~a~}~%" name fields)
  (finish-output))

;;; ------------------------------------------------------------------
;;; Raw MQTT over sockets

(defun open-raw (port)
  (let ((sock (usocket:socket-connect "127.0.0.1" port :element-type '(unsigned-byte 8)
                                                       :nodelay t)))
    sock))

(defun raw-stream (sock) (usocket:socket-stream sock))

(defun send-packet (stream packet)
  (write-sequence (mqtt5:encode-packet packet) stream)
  (finish-output stream))

(defun raw-connect (sock client-id &key (keep-alive 0))
  (let ((s (raw-stream sock)))
    (send-packet s (make-instance 'mqtt5:connect-packet :client-id client-id
                                                        :keep-alive keep-alive))
    (let ((p (mqtt5:read-packet s)))
      (unless (and (typep p 'mqtt5:connack-packet) (zerop (mqtt5:packet-reason-code p)))
        (error "CONNECT refused: ~s" p)))
    sock))

(defun raw-subscribe (sock filter qos)
  (let ((s (raw-stream sock)))
    (send-packet s (make-instance 'mqtt5:subscribe-packet
                                  :id 1
                                  :subscriptions (list (mqtt5:make-subscription filter :qos qos))))
    (let ((p (mqtt5:read-packet s)))
      (unless (typep p 'mqtt5:suback-packet) (error "SUBSCRIBE failed: ~s" p)))))

(defun close-raw (sock)
  (ignore-errors
   (let ((s (raw-stream sock)))
     (write-sequence (mqtt5:encode-packet (make-instance 'mqtt5:disconnect-packet)) s)
     (finish-output s)))
  (ignore-errors (usocket:socket-close sock)))

(defun read-fully (stream buf end)
  (let ((got 0))
    (loop while (< got end)
          do (let ((pos (read-sequence buf stream :start got :end end)))
               (when (= pos got) (return-from read-fully nil))
               (setf got pos)))
    t))

(defun read-raw-packet (stream buf)
  "Read one packet into BUF (grown if needed). Returns the first byte, the
body length and the buffer, or NIL at end of stream."
  (let ((b1 (read-byte stream nil nil)))
    (unless b1 (return-from read-raw-packet nil))
    (let ((len 0) (shift 0))
      (loop (let ((b (read-byte stream)))
              (setf len (logior len (ash (logand b #x7F) shift)))
              (incf shift 7)
              (when (< b 128) (return))))
      (when (> len (length buf))
        (setf buf (make-array len :element-type '(unsigned-byte 8))))
      (unless (read-fully stream buf len)
        (return-from read-raw-packet nil))
      (values b1 len buf))))

(defun get-u64 (buf start)
  (let ((v 0))
    (loop for i from start below (+ start 8)
          do (setf v (logior (ash v 8) (aref buf i))))
    v))

(defun put-u64 (buf start v)
  (loop for i from (+ start 7) downto start
        do (setf (aref buf i) (logand v #xFF)
                 v (ash v -8))))

(defun publish-template (topic qos)
  "A pre-encoded PUBLISH, and the offsets of its packet id (or NIL) and of its
timestamp in the payload."
  (let* ((payload (make-array *payload* :element-type '(unsigned-byte 8)
                                        :initial-element 120))
         (octets (mqtt5:encode-packet
                  (make-instance 'mqtt5:publish-packet :topic topic :qos qos
                                                       :id (and (plusp qos) 1)
                                                       :payload payload)))
         (n (length octets))
         (topic-len (length (sb-ext:string-to-octets topic :external-format :utf-8)))
         (header (- n (+ 2 topic-len (if (plusp qos) 2 0) 1 *payload*))))
    (values octets
            (and (plusp qos) (+ header 2 topic-len))
            (- n 8))))

;;; ------------------------------------------------------------------
;;; Throughput runs

(defstruct (sink (:constructor make-sink ()))
  (received 0 :type fixnum)
  (latencies (make-array 1024 :element-type 'fixnum :adjustable t :fill-pointer 0))
  (last-at 0)
  thread)

(defun subscriber-loop (sock sink window qos-ack)
  "Read PUBLISHes, record their latency, acknowledge QoS 1, and release one
unit of the publishers' window per message."
  (let* ((stream (raw-stream sock))
         (buf (make-array 65536 :element-type '(unsigned-byte 8)))
         (ack (make-array 4 :element-type '(unsigned-byte 8)
                            :initial-contents '(#x40 2 0 0)))
         (unsignalled 0))
    (handler-case
        (loop
          (multiple-value-bind (b1 len nbuf) (read-raw-packet stream buf)
            (unless b1 (return))
            (setf buf nbuf)
            (when (= (ash b1 -4) 3)
              (let* ((qos (ldb (byte 2 1) b1))
                     (topic-len (logior (ash (aref buf 0) 8) (aref buf 1)))
                     (sent (get-u64 buf (- len 8)))
                     (now (micros)))
                (vector-push-extend (- now sent) (sink-latencies sink))
                (incf (sink-received sink))
                (setf (sink-last-at sink) now)
                (when (and qos-ack (plusp qos))
                  (setf (aref ack 2) (aref buf (+ 2 topic-len))
                        (aref ack 3) (aref buf (+ 3 topic-len)))
                  (write-sequence ack stream)
                  (unless (listen stream) (finish-output stream)))
                ;; Release the window in batches, waking publishers less.
                (when (or (>= (incf unsignalled) 16) (not (listen stream)))
                  (sb-thread:signal-semaphore window unsignalled)
                  (setf unsignalled 0))))))
      (error () nil))
    (when (plusp unsignalled) (sb-thread:signal-semaphore window unsignalled))))

(defun publisher-loop (sock topic qos window copies deadline counter)
  "Publish on TOPIC until DEADLINE, waiting for COPIES window units per
message. PUBACKs are read and discarded by a helper thread."
  (multiple-value-bind (octets id-at time-at) (publish-template topic qos)
    (let* ((stream (raw-stream sock))
           (acker (when (plusp qos)
                    (sb-thread:make-thread
                     (lambda ()
                       (let ((buf (make-array 64 :element-type '(unsigned-byte 8))))
                         (handler-case
                             (loop (multiple-value-bind (b1 len nbuf)
                                       (read-raw-packet stream buf)
                                     (declare (ignore len))
                                     (unless b1 (return))
                                     (setf buf nbuf)))
                           (error () nil))))
                     :name "bench acker")))
           (id 0)
           (sent 0))
      (handler-case
          (loop while (< (micros) deadline)
                do (when (sb-thread:wait-on-semaphore window :n copies :timeout 1)
                     (when id-at
                       (setf id (1+ (mod id 65535)))
                       (setf (aref octets id-at) (ash id -8)
                             (aref octets (1+ id-at)) (logand id #xFF)))
                     (put-u64 octets time-at (micros))
                     (write-sequence octets stream)
                     (finish-output stream)
                     (incf sent)))
        (error (e) (format t "~&publisher error: ~a~%" e)))
      (sb-ext:atomic-incf (car counter) sent)
      acker)))

(defun run-throughput (name &key (publishers 1) (subscribers 1) (qos 0) store)
  "Start a broker, connect SUBSCRIBERS subscribers to bench/# and PUBLISHERS
publishers, publish for *SECONDS* seconds, and report."
  (let ((broker (mqtt5:make-broker :listeners '((:host "127.0.0.1" :port 0))
                                   :store store))
        (subs '()) (pubs '()) (sinks '()) (ackers '())
        (counter (list 0)))
    (mqtt5:start-broker broker)
    (unwind-protect
         (let* ((port (mqtt5:broker-listener-port broker))
                (window (sb-thread:make-semaphore
                         :count (* *window* publishers subscribers))))
           (dotimes (i subscribers)
             (let ((sock (raw-connect (open-raw port) (format nil "sub~d" i)))
                   (sink (make-sink)))
               (raw-subscribe sock "bench/#" qos)
               (push sock subs)
               (push sink sinks)
               (setf (sink-thread sink)
                     (sb-thread:make-thread #'subscriber-loop
                                            :name "bench subscriber"
                                            :arguments (list sock sink window t)))))
           (dotimes (i publishers)
             (push (raw-connect (open-raw port) (format nil "pub~d" i)) pubs))
           (let* ((start (micros))
                  (cpu0 (get-internal-run-time))
                  (consed0 (sb-ext:get-bytes-consed))
                  (flushes0 (car *broker-flushes*))
                  (deadline (+ start (* *seconds* 1000000)))
                  (threads
                    (loop for sock in pubs
                          for i from 0
                          collect (let ((sock sock) (i i))
                                    (sb-thread:make-thread
                                     (lambda ()
                                       (publisher-loop sock (format nil "bench/~d/data" i)
                                                       qos window subscribers deadline
                                                       counter))
                                     :name "bench publisher")))))
             (dolist (th threads)
               (let ((acker (sb-thread:join-thread th :default nil)))
                 (when acker (push acker ackers))))
             ;; Let the last messages arrive.
             (let ((expected (* (car counter) subscribers)))
               (loop with until = (+ (micros) 5000000)
                     while (and (< (reduce #'+ sinks :key #'sink-received) expected)
                                (< (micros) until))
                     do (sleep 0.01))
               (let* ((received (reduce #'+ sinks :key #'sink-received))
                      (cpu (- (get-internal-run-time) cpu0))
                      (consed (- (sb-ext:get-bytes-consed) consed0))
                      (flushes (- (car *broker-flushes*) flushes0))
                      (end (max (reduce #'max sinks :key #'sink-last-at) (1+ start)))
                      (rate (/ received (/ (- end start) 1000000.0))))
                 (multiple-value-bind (p50 p99)
                     (latency-summary (mapcar #'sink-latencies sinks))
                   (report name
                           (format nil "~10,0f msgs/s" rate)
                           (format nil "p50 ~7,2f ms" (/ p50 1000.0))
                           (format nil "p99 ~7,2f ms" (/ p99 1000.0))
                           (format nil "~5,1f us/msg" (/ cpu (max received 1)))
                           (format nil "~6,0f B/msg" (/ consed (max received 1)))
                           (format nil "~4,2f flushes/msg" (/ flushes (max received 1)))
                           (format nil "(~d delivered~:[~;, ~:*~d lost~])"
                                   received
                                   (and (/= received expected) (- expected received)))))))))
      (dolist (s pubs) (close-raw s))
      (dolist (s subs) (close-raw s))
      (dolist (sink sinks) (sb-thread:join-thread (sink-thread sink) :default nil))
      (dolist (a ackers) (sb-thread:join-thread a :default nil))
      (mqtt5:stop-broker broker))))

;;; ------------------------------------------------------------------
;;; Scenarios

(defun scenario-fan-in ()
  (run-throughput (format nil "fan-in ~d->1 QoS 0" *publishers*)
                  :publishers *publishers* :qos 0)
  (run-throughput (format nil "fan-in ~d->1 QoS 1" *publishers*)
                  :publishers *publishers* :qos 1))

(defun scenario-fan-out ()
  (run-throughput (format nil "fan-out 1->~d QoS 0" *subscribers*)
                  :subscribers *subscribers* :qos 0)
  (run-throughput (format nil "fan-out 1->~d QoS 1" *subscribers*)
                  :subscribers *subscribers* :qos 1))

(defun scenario-store ()
  (let ((dir (uiop:ensure-directory-pathname
              (merge-pathnames (format nil "mqtt5-bench-~d/" (random 1000000 (make-random-state t)))
                               (uiop:temporary-directory)))))
    (unwind-protect
         (run-throughput (format nil "file store ~d->1 QoS 1" *store-publishers*)
                         :publishers *store-publishers* :qos 1
                         :store (mqtt5:make-file-store dir))
      (uiop:delete-directory-tree dir :validate t :if-does-not-exist :ignore))))

(defun scenario-connections ()
  (let ((broker (mqtt5:make-broker :listeners '((:host "127.0.0.1" :port 0))))
        (socks '()))
    (mqtt5:start-broker broker)
    (unwind-protect
         (let* ((port (mqtt5:broker-listener-port broker))
                (rss0 (progn (dynamic-kb) (memory-kb)))
                (dyn0 (dynamic-kb))
                (threads0 (length (sb-thread:list-all-threads)))
                (start (micros))
                (connected 0)
                (wanted (min *connections* (connection-capacity)))
                (failure nil))
           (when (< wanted *connections*)
             (format t "~&  ~d connections asked for, ~d possible: descriptor limit ~d~:[~;, ~
                        and SBCL on macOS selects only on descriptors below 1024~]~%"
                     *connections* wanted (open-files-limit) *descriptor-ceiling*))
           (handler-case
               (dotimes (i wanted)
                 (push (raw-connect (open-raw port) (format nil "conn~d" i)) socks)
                 (incf connected))
             (error (e) (setf failure e)))
           (let* ((elapsed (/ (- (micros) start) 1000000.0))
                  (dyn1 (dynamic-kb))
                  (rss1 (memory-kb))
                  (threads1 (length (sb-thread:list-all-threads))))
             (report (format nil "connect ~d clients" connected)
                     (format nil "~10,0f conn/s" (/ connected (max elapsed 1e-6)))
                     (format nil "heap ~,1f KB/conn" (/ (- dyn1 dyn0) (max connected 1)))
                     (format nil "~:[RSS~;footprint~] ~,1f KB/conn" (find :darwin *features*) (/ (- rss1 rss0) (max connected 1)))
                     (format nil "threads +~d" (- threads1 threads0))
                     (format nil "(fd limit ~a)" (open-files-limit)))
             (when failure
               (format t "~&  stopped after ~d: ~a~%" connected failure))
             (let ((t0 (micros)))
               (dolist (s socks) (close-raw s))
               (setf socks nil)
               (loop until (zerop (length (mqtt5:broker-clients broker)))
                     repeat 2000 do (sleep 0.01))
               (report (format nil "disconnect ~d clients" connected)
                       (format nil "~10,0f conn/s"
                               (/ connected (max 1e-6 (/ (- (micros) t0) 1000000.0))))))))
      (dolist (s socks) (ignore-errors (usocket:socket-close s)))
      (mqtt5:stop-broker broker))))

(defun scenario-trie ()
  (let* ((random (sb-ext:seed-random-state 42))
         (root (mqtt5::make-tnode))
         (sites 100) (devices 1000)
         (metrics #("temp" "hum" "pres" "volt"))
         (n *subscriptions*))
    (flet ((filter ()
             (let ((s (random sites random)) (d (random devices random))
                   (m (aref metrics (random 4 random))))
               (case (random 10 random)
                 ((0 1 2 3 4 5 6) (format nil "site/~d/dev/~d/~a" s d m))
                 ((7) (format nil "site/~d/dev/+/~a" s m))
                 ((8) (format nil "site/+/dev/~d/#" d))
                 (t (format nil "site/~d/dev/~d/#" s d))))))
      (let ((filters (loop repeat n collect (filter)))
            (t0 (micros)))
        (loop for f in filters
              for i from 0
              do (mqtt5::trie-insert root f (format nil "c~d" i) t))
        (let ((insert-s (/ (- (micros) t0) 1000000.0))
              (topics (coerce (loop repeat 10000
                                    collect (format nil "site/~d/dev/~d/~a"
                                                    (random sites random)
                                                    (random devices random)
                                                    (aref metrics (random 4 random))))
                              'vector))
              (matches 0) (count 0)
              (consed0 (sb-ext:get-bytes-consed))
              (deadline (+ (micros) (* (max 1 (floor *seconds* 2)) 1000000)))
              (t1 (micros)))
          (loop while (< (micros) deadline)
                do (loop for topic across topics
                         do (incf matches (length (mqtt5::trie-match root topic)))
                            (incf count)))
          (let ((match-s (/ (- (micros) t1) 1000000.0)))
            (report (format nil "trie ~d subscriptions" n)
                    (format nil "~10,0f matches/s" (/ count match-s))
                    (format nil "~,1f subs/match" (/ matches (max count 1)))
                    (format nil "~,0f B/match" (/ (- (sb-ext:get-bytes-consed) consed0)
                                                  (max count 1)))
                    (format nil "insert ~,0f/s" (/ n (max insert-s 1e-6))))))))))

(defun fake-subscriber (broker client-id filter qos &key identifier)
  "A connected session subscribed to FILTER whose packets collect in its
connection's outbox: what ROUTE-MESSAGE sees, without threads or sockets."
  (let ((session (mqtt5::make-session client-id))
        (conn (make-instance 'mqtt5::broker-connection :broker broker :transport nil
                                                       :connect-deadline 0))
        (entry (mqtt5::make-sub-entry (mqtt5:make-subscription filter :qos qos)
                                      filter nil identifier)))
    (setf (mqtt5::conn-state conn) :connected
          (mqtt5::conn-session conn) session
          (mqtt5::conn-client-id conn) client-id
          (mqtt5::session-connection session) conn
          (gethash client-id (mqtt5::broker-sessions broker)) session
          (gethash filter (mqtt5::session-subscriptions session)) entry)
    (mqtt5::trie-insert (mqtt5::broker-trie broker) filter client-id entry)
    session))

(defun route-run (subscribers qos)
  (let* ((broker (mqtt5:make-broker))
         (sessions (loop for i below subscribers
                         collect (fake-subscriber broker (format nil "sub~d" i)
                                                  "bench/#" qos)))
         (payload (make-array *payload* :element-type '(unsigned-byte 8)
                                        :initial-element 120))
         (count 0)
         (deadline (+ (micros) (* (max 1 (floor *seconds* 2)) 1000000)))
         (consed0 (sb-ext:get-bytes-consed))
         (cpu0 (thread-cpu-micros))
         (drain 0))
    (loop while (< (micros) deadline)
          do (mqtt5::with-broker-lock (broker)
               (mqtt5::publish-stored
                broker
                (mqtt5::make-stored-message
                 (mqtt5:make-message :topic "bench/1/data" :payload payload :qos qos)
                 :origin "pub")))
             (incf count)
             ;; Empty the outboxes and acknowledge, outside the timing as
             ;; far as possible: a writer thread and PUBACKs would.
             (let ((t0 (thread-cpu-micros)))
               (dolist (s sessions)
                 (mqtt5::mailbox-drain (mqtt5::conn-outbox (mqtt5::session-connection s)))
                 (clrhash (mqtt5::session-inflight s)))
               (incf drain (- (thread-cpu-micros) t0))))
    (let ((cpu (- (thread-cpu-micros) cpu0 drain)))
      (report (format nil "route 1->~d QoS ~d" subscribers qos)
              (format nil "~8,2f us/publish" (/ cpu (max count 1)))
              (format nil "~6,2f us/delivery" (/ cpu (max 1 (* count subscribers))))
              (format nil "~7,0f B/publish" (/ (- (sb-ext:get-bytes-consed) consed0)
                                               (max count 1)))))))

(defun scenario-route ()
  (route-run 1 0)
  (route-run 1 1)
  (route-run *subscribers* 0)
  (route-run *subscribers* 1))

(defparameter *scenarios*
  ;; Connections first, while the heap is small, so its memory figures are
  ;; least disturbed by garbage from the others.
  '((:connections . scenario-connections)
    (:trie . scenario-trie)
    (:route . scenario-route)
    (:fan-in . scenario-fan-in)
    (:fan-out . scenario-fan-out)
    (:store . scenario-store)))

(defun run-scenario (fn)
  (if *profile*
      (progn
        (sb-sprof:start-profiling :max-samples 200000 :mode :cpu :sample-interval 0.001
                                  :threads :all)
        (unwind-protect (funcall fn)
          (sb-sprof:stop-profiling)
          (sb-sprof:report :type *profile* :max 60)
          (sb-sprof:reset)))
      (funcall fn)))

(defun run ()
  (format t "~&mqtt5 broker benchmark: ~a ~a, ~d s per run, ~d-byte payloads, window ~d~%"
          (lisp-implementation-type) (lisp-implementation-version) *seconds* *payload* *window*)
  (let ((wanted (or (env-list "BENCH_SCENARIOS") (mapcar #'car *scenarios*)))
        (start (micros)))
    (dolist (name wanted)
      (let ((fn (cdr (assoc name *scenarios*))))
        (if fn
            (run-scenario fn)
            (format t "~&unknown scenario ~(~a~)~%" name))))
    (format t "~&total ~,1f s~%" (/ (- (micros) start) 1000000.0))))

(run)
