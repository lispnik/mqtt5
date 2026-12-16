;;;; persistence-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5/tests)

(def-suite persistence :in mqtt5 :description "Broker state across restarts")
(in-suite persistence)

;;; ------------------------------------------------------------------
;;; Helpers

(defun temp-store-directory ()
  (let ((dir (uiop:ensure-directory-pathname
              (format nil "~a/mqtt5-store-~d/"
                      (string-right-trim "/" (namestring (uiop:temporary-directory)))
                      (random 1000000000 (make-random-state t))))))
    (ensure-directories-exist dir)
    dir))

(defmacro with-store-directory ((var) &body body)
  `(let ((,var (temp-store-directory)))
     (unwind-protect (progn ,@body)
       (uiop:delete-directory-tree ,var :validate t :if-does-not-exist :ignore))))

(defun durable-client (client-id &rest args)
  "A client whose session outlives its connection."
  (apply #'test-client (append args (list :client-id client-id :clean-start nil
                                          :session-expiry-interval 3600))))

(defmacro with-durable-client ((var client-id &rest args) &body body)
  `(let ((,var (durable-client ,client-id ,@args)))
     (connect ,var)
     (unwind-protect (progn ,@body)
       (ignore-errors (disconnect ,var)))))

(defun store-files (dir)
  (sort (mapcar #'file-namestring
                (directory (merge-pathnames (make-pathname :name :wild :type :wild) dir)))
        #'string<))

;;; A canonical dump of the state a store keeps, to compare a running broker
;;; with one loaded from its records.

(defun dump-message (stored)
  (let ((m (stored-message-message stored)))
    (list (message-topic m) (coerce (message-payload m) 'list) (message-qos m)
          (message-retain m) (message-properties m) (stored-message-origin stored)
          (and (stored-message-expires-at stored) t))))

(defun dump-delivery (d)
  (list (delivery-packet-id d) (and (delivery-packet-id d) (delivery-state d))
        (delivery-qos d) (delivery-retain d) (delivery-sub-ids d)
        (dump-message (delivery-stored d))))

(defun dump-session (s)
  (if (zerop (session-expiry-interval s))
      ;; Kept only for its will.
      (when (session-will s)
        (list (session-client-id s) :will (dump-message (session-will s))
              (session-will-delay s)))
      (list (session-client-id s)
            (session-expiry-interval s)
            (and (session-will s) (dump-message (session-will s)))
            (session-will-delay s)
            (sort (loop for key being the hash-keys of (session-subscriptions s)
                          using (hash-value e)
                        collect (let ((sub (sub-entry-subscription e)))
                                  (list key (sub-entry-filter e) (sub-entry-share-name e)
                                        (sub-entry-identifier e) (subscription-qos sub)
                                        (subscription-no-local sub)
                                        (subscription-retain-as-published sub)
                                        (subscription-retain-handling sub))))
                  #'string< :key #'first)
            (sort (loop for id being the hash-keys of (session-inbound-qos2 s) collect id) #'<)
            (mapcar #'dump-delivery
                    (sort (loop for d being the hash-values of (session-inflight s) collect d)
                          #'< :key #'delivery-seq))
            (mapcar #'dump-delivery (copy-list (mqtt5::fifo-head (session-pending s)))))))

(defun dump-state (broker)
  "Broker lock held."
  (list (sort (remove nil (loop for s being the hash-values of (broker-sessions broker)
                                collect (dump-session s)))
              #'string< :key #'first)
        (sort (loop for topic being the hash-keys of (broker-retained broker)
                      using (hash-value stored)
                    unless (mqtt5::sys-topic-p topic)
                      collect (cons topic (dump-message stored)))
              #'string< :key #'first)))

(defun reference-errors (broker)
  "Messages whose reference count disagrees with the references the store
records. Broker lock held."
  (let ((counts (make-hash-table :test 'eq))
        (errors '()))
    (flet ((ref (stored) (incf (gethash stored counts 0))))
      (loop for s being the hash-values of (broker-sessions broker)
            when (session-logged s)
              do (when (mqtt5::session-logged-will s) (ref (mqtt5::session-logged-will s)))
                 (loop for d being the hash-values of (session-inflight s)
                       when (mqtt5::delivery-id d) do (ref (delivery-stored d)))
                 (loop for d in (mqtt5::fifo-head (session-pending s))
                       when (mqtt5::delivery-id d) do (ref (delivery-stored d))))
      (loop for topic being the hash-keys of (broker-retained broker) using (hash-value stored)
            unless (mqtt5::sys-topic-p topic) do (ref stored)))
    (maphash (lambda (stored n)
               (unless (and (stored-message-id stored) (= n (stored-message-refs stored)))
                 (push (list (message-topic (stored-message-message stored))
                             :expected n :refs (stored-message-refs stored)
                             :id (stored-message-id stored))
                       errors)))
             counts)
    errors))

(defun reload-matches-p (broker store)
  "True if loading STORE's records reproduces BROKER's kept state."
  (multiple-value-bind (live records refs)
      (with-broker-lock (broker)
        (values (dump-state broker) (mqtt5::memory-store-records store)
                (reference-errors broker)))
    (let ((fresh (make-broker)))
      (with-broker-lock (fresh)
        (load-broker-state fresh records)
        (let ((loaded (dump-state fresh)))
          (is (null refs) "reference counts: ~s" refs)
          (is (equal live loaded) "live ~s~%loaded ~s" live loaded)
          (and (null refs) (equal live loaded)))))))

;;; ------------------------------------------------------------------
;;; Records and files

(test crc32-check-value
  (is (= #xCBF43926 (crc32 (map '(simple-array (unsigned-byte 8) (*)) #'char-code "123456789"))))
  (is (= 0 (crc32 (octets)))))

(test torn-log-tail-is-ignored
  "A record cut short by a crash, or with a bad checksum, ends the log; the
whole records before it load."
  (let* ((records (list (octets 1 2 3) (octets) (octets 4 5 6 7 8)))
         (file (concatenate '(vector (unsigned-byte 8)) mqtt5::+store-magic+
                            (reduce (lambda (a b) (concatenate '(vector (unsigned-byte 8)) a b))
                                    (mapcar #'frame-record records))))
         (file (coerce file '(simple-array (unsigned-byte 8) (*))))
         (last-start (- (length file) 13)))
    (is (equalp records (parse-record-file file)))
    (loop for end from last-start below (length file)
          do (is (equalp (butlast records) (parse-record-file (subseq file 0 end)))))
    (let ((bad (copy-seq file)))
      (incf (aref bad (1- (length bad))))
      (setf (aref bad (1- (length bad))) (mod (aref bad (1- (length bad))) 256))
      (is (equalp (butlast records) (parse-record-file bad))))))

;;; ------------------------------------------------------------------
;;; Restarts

(defun restart-keeps-state (make-store)
  (let ((store (funcall make-store)))
    (with-test-broker (:store store)
      (with-durable-client (sub "sub")
        (subscribe sub '(("q/#" :qos 2)) :subscription-identifier 5)
        (subscribe sub '(("$share/g/s/#" :qos 1))))
      (with-test-client (pub :client-id "pub")
        (dotimes (i 3) (publish pub "q/x" (format nil "q~d" i) :qos 1))
        (publish pub "q/y" "two" :qos 2)
        (publish pub "s/1" "shared" :qos 1)
        (publish pub "q/zero" "dropped: QoS 0 is not queued" :qos 0)
        (publish pub "keep/a" "A" :qos 1 :retain t)
        (publish pub "keep/b" "B" :retain t)
        (publish pub "keep/b" "" :retain t)))
    (with-test-broker (:store store)
      (is (equal '("sub") (broker-session-ids *broker*)))
      (is (equal '("keep/a") (mapcar #'message-topic (broker-retained-messages *broker*))))
      (with-durable-client (sub "sub")
        (is (client-session-present sub))
        (let ((got (receive-all sub)))
          (is (equal '("q0" "q1" "q2" "two" "shared") (payloads got)))
          (is (equal '(5) (message-property (first got) :subscription-identifiers))))
        ;; The subscriptions survived too.
        (with-test-client (pub :client-id "pub")
          (publish pub "q/after" "after" :qos 1)
          (publish pub "s/2" "shared after" :qos 1))
        (is (equal '("after" "shared after") (payloads (receive-all sub))))))))

(test memory-store-restart
  (restart-keeps-state #'make-memory-store))

(test file-store-restart
  (with-store-directory (dir)
    (restart-keeps-state (lambda () (make-file-store dir)))
    (is (equal '("lock" "log.0000000002" "snapshot.0000000002") (store-files dir)))))

(test file-store-sync-modes
  (dolist (sync '(:ack :interval :none))
    (with-store-directory (dir)
      (restart-keeps-state (lambda () (make-file-store dir :sync sync :sync-interval 0.05))))))

(test inflight-messages-resent-after-restart
  "An unacknowledged QoS 1 message is resent with DUP and its packet
identifier after a restart (4.4)."
  (let ((store (make-memory-store))
        (first-id nil))
    (with-test-broker (:store store)
      (with-raw-connection (s)
        (raw-connect s :client-id "raw" :clean-start nil
                       :properties '(:session-expiry-interval 3600))
        (raw-send s (make-instance 'subscribe-packet :id 1
                                                     :subscriptions (list (make-subscription
                                                                           "t" :qos 1))))
        (raw-read s)
        (with-test-client (pub :client-id "pub")
          (publish pub "t" "unacked" :qos 1))
        (let ((p (raw-read s)))
          (is (typep p 'publish-packet))
          (is (not (packet-dup p)))
          (setf first-id (packet-id p)))))
    (with-test-broker (:store store)
      (with-raw-connection (s)
        (let ((ack (raw-connect s :client-id "raw" :clean-start nil
                                  :properties '(:session-expiry-interval 3600))))
          (is (packet-session-present ack)))
        (let ((p (raw-read s)))
          (is (typep p 'publish-packet))
          (is (packet-dup p))
          (is (eql first-id (packet-id p)))
          (is (equalp (map 'vector #'char-code "unacked") (packet-payload p))))))))

(test qos2-state-survives-restart
  "Both directions of an unfinished QoS 2 exchange continue after a restart:
an inbound packet identifier awaiting PUBREL, and an outbound message
awaiting PUBCOMP (4.3.3, MQTT-4.4.0-1)."
  (let ((store (make-memory-store)))
    (with-test-broker (:store store)
      (with-raw-connection (s)
        (raw-connect s :client-id "raw" :clean-start nil
                       :properties '(:session-expiry-interval 3600))
        (raw-send s (make-instance 'subscribe-packet :id 1
                                                     :subscriptions (list (make-subscription
                                                                           "out" :qos 2))))
        (raw-read s)
        ;; Inbound: PUBLISH, PUBREC; no PUBREL yet.
        (raw-send s (make-instance 'publish-packet :topic "in" :qos 2 :id 7 :payload "x"))
        (is (typep (raw-read s) 'pubrec-packet))
        ;; Outbound: PUBLISH, our PUBREC, the broker's PUBREL; no PUBCOMP yet.
        (with-test-client (pub :client-id "pub")
          (publish pub "out" "o" :qos 2))
        (let ((p (raw-read s)))
          (is (typep p 'publish-packet))
          (raw-send s (make-instance 'pubrec-packet :id (packet-id p)))
          (let ((rel (raw-read s)))
            (is (typep rel 'pubrel-packet))
            (is (eql (packet-id p) (packet-id rel)))))))
    (with-test-broker (:store store)
      (with-raw-connection (s)
        (raw-connect s :client-id "raw" :clean-start nil
                       :properties '(:session-expiry-interval 3600))
        (let ((rel (raw-read s)))
          (is (typep rel 'pubrel-packet) "the PUBREL is resent, got ~s" rel)
          (raw-send s (make-instance 'pubcomp-packet :id (packet-id rel))))
        (raw-send s (make-instance 'pubrel-packet :id 7))
        (let ((comp (raw-read s)))
          (is (typep comp 'pubcomp-packet))
          (is (eql 0 (packet-reason-code comp))))))))

(test wills-published-after-restart
  "The will of a client connected when the broker stops is published after
the restart, not during the stop."
  (let ((store (make-memory-store)))
    (with-test-broker (:store store)
      (with-durable-client (watcher "watcher")
        (subscribe watcher "wills/#" :qos 1))
      (let ((c (test-client :client-id "dying" :keep-alive 0
                            :will '(:topic "wills/dying" :payload "gone" :qos 1))))
        (connect c)))
    (with-test-broker (:store store)
      (with-durable-client (watcher "watcher")
        (is (equal '("gone") (payloads (receive-all watcher)))))
      (is (equal '("watcher") (broker-session-ids *broker*))))))

(test stop-can-publish-wills
  (let ((store (make-memory-store)))
    (let ((b (make-broker :listeners '((:host "127.0.0.1" :port 0)) :store store)))
      (start-broker b)
      (let ((*port* (broker-listener-port b)))
        (with-durable-client (watcher "watcher")
          (subscribe watcher "wills/#" :qos 1))
        (connect (test-client :client-id "dying" :keep-alive 0
                              :will '(:topic "wills/dying" :payload "gone" :qos 1))))
      (stop-broker b :publish-wills t))
    (with-test-broker (:store store)
      (with-durable-client (watcher "watcher")
        (is (equal '("gone") (payloads (receive-all watcher))))))))

(test expiry-counts-while-stopped
  "Session and message expiry intervals keep counting while the broker is
down (3.1.2.11.2, 3.3.2.3.3)."
  (let ((store (make-memory-store)))
    (with-test-broker (:store store)
      (connect (durable-client "short" :session-expiry-interval 1))
      (with-durable-client (sub "sub")
        (subscribe sub "t" :qos 1))
      (with-test-client (pub :client-id "pub")
        (publish pub "t" "brief" :qos 1 :properties '(:message-expiry-interval 1))
        (publish pub "t" "lasting" :qos 1)))
    (sleep 2.2)
    (with-test-broker (:store store)
      (is (wait-until (lambda () (equal '("sub") (broker-session-ids *broker*)))))
      (with-durable-client (sub "sub")
        (is (equal '("lasting") (payloads (receive-all sub))))))))

(test file-store-compacts
  (with-store-directory (dir)
    (let ((store (make-file-store dir :compact-size 2000)))
      (with-test-broker (:store store)
        (with-durable-client (sub "sub")
          (subscribe sub "t" :qos 1))
        (with-test-client (pub :client-id "pub")
          (dotimes (i 200)
            (publish pub "t" (format nil "~d" i) :qos 1)
            (publish pub (format nil "r/~d" (mod i 7)) (format nil "~d" i) :retain t)))
        (with-durable-client (sub "sub")
          (is (= 200 (length (receive-all sub)))))
        (is (wait-until (lambda () (< (length (store-files dir)) 4)))))
      (let ((generation (parse-integer (pathname-type (first (directory (merge-pathnames
                                                                         "snapshot.*" dir)))))))
        (is (> generation 3) "compacted ~d times" generation))
      (with-test-broker (:store store)
        (is (= 7 (broker-retained-count *broker*)))
        (is (equal (loop for i from 193 below 200 collect (princ-to-string i))
                   (sort (mapcar #'message-payload-string (broker-retained-messages *broker*))
                         #'string<)))
        (with-durable-client (sub "sub")
          (is (null (receive-all sub :timeout 0.2))))))))

(test store-is-locked
  (with-store-directory (dir)
    (with-test-broker (:store (make-file-store dir))
      (signals mqtt-error
        (start-broker (make-broker :listeners '((:host "127.0.0.1" :port 0))
                                   :store (make-file-store dir)))))))

(test failed-store-refuses-qos1
  "After the store fails, QoS 1/2 PUBLISHes are refused with 0x80 instead of
acknowledged as kept; QoS 0 still flows."
  (with-store-directory (dir)
    (let* ((errors '())
           (store (make-file-store dir)))
      (with-test-broker (:store store :on-store-error (lambda (e) (push e errors)))
        (with-test-client (sub :client-id "sub")
          (subscribe sub "t" :qos 1)
          (with-test-client (pub :client-id "pub")
            (is (eql 0 (publish pub "t" "before" :qos 1)))
            (mqtt5::file-store-fail store (make-condition 'simple-error
                                                          :format-control "disk on fire"))
            (is (= 1 (length errors)))
            (signals operation-failed (publish pub "t" "after" :qos 1))
            (publish pub "t" "qos0")
            (is (equal '("before" "qos0") (payloads (receive-all sub))))))))))

;;; ------------------------------------------------------------------
;;; The store mirrors the broker: random traffic, then compare the live
;;; state with the state loaded from the store's records.

(test store-mirrors-broker
  (let ((*random-state* (sb-ext:seed-random-state 12345))
        (store (make-memory-store))
        (ids '("a" "b" "c" "d"))
        (topics '("x/1" "x/2" "y/1" "$SYS/z"))
        (filters '("x/#" "x/+" "y/1" "$share/g/x/#" "#")))
    (with-test-broker (:store store :max-queued-messages 30)
      (let ((clients (make-hash-table :test 'equal)))
        (flet ((client (id) (gethash id clients))
               (pick (list) (nth (random (length list)) list)))
          (unwind-protect
               (dotimes (step 400)
                 (let* ((id (pick ids))
                        (c (client id)))
                   (handler-case
                       (if (null c)
                           (let ((c (test-client
                                     :client-id id :clean-start (zerop (random 3))
                                     :keep-alive 0
                                     :session-expiry-interval (pick '(0 60 60 #xFFFFFFFF))
                                     :receive-maximum (pick '(1 2 65535))
                                     :will (when (zerop (random 2))
                                             (list :topic (format nil "will/~a" id)
                                                   :payload "w" :qos (random 3)
                                                   :retain (zerop (random 4))
                                                   :properties
                                                   (when (zerop (random 2))
                                                     '(:will-delay-interval 30)))))))
                             (connect c)
                             (setf (gethash id clients) c))
                           (case (random 7)
                             (0 (subscribe c (list (list (pick filters) :qos (random 3)))
                                           :subscription-identifier
                                           (when (zerop (random 2)) (1+ (random 9)))))
                             (1 (unsubscribe c (pick filters)))
                             ((2 3 4) (publish c (pick topics) (format nil "~d" step)
                                               :qos (random 3)
                                               :retain (zerop (random 3))))
                             (5 (publish c (pick topics) "" :retain t))
                             (6 (remhash id clients)
                                (case (random 3)
                                  (0 (disconnect c))
                                  (1 (disconnect c :reason-code 4))
                                  (2 (kill-connection c) (ignore-errors (disconnect c)))))))
                     (error () (remhash id clients) (ignore-errors (disconnect c))))
                   (when (zerop (mod step 50))
                     (sleep 0.2)
                     (unless (reload-matches-p *broker* store)
                       (return)))))
            (loop for c being the hash-values of clients do (ignore-errors (disconnect c))))
          (sleep 0.3)
          (reload-matches-p *broker* store))))))

;;; ------------------------------------------------------------------
;;; Crash: kill -9 a broker process while clients publish; every message it
;;; acknowledged must be delivered after a restart.

(defun start-broker-process (port dir)
  (let ((script (merge-pathnames "broker.lisp" dir)))
    (with-open-file (s script :direction :output :if-exists :supersede)
      (with-standard-io-syntax
        (let ((*print-readably* nil))
          (format s "(require :asdf)~%(push ~s asdf:*central-registry*)~%~
                     (asdf:load-system \"mqtt5\")~%~
                     (mqtt5:start-broker (mqtt5:make-broker :listeners '((:host \"127.0.0.1\" :port ~d)) ~
                     :store (mqtt5:make-file-store ~s)))~%~
                     (format t \"ready~~%\")~%(finish-output)~%(loop (sleep 1))~%"
                  (asdf:system-source-directory "mqtt5") port
                  (namestring (merge-pathnames "store/" dir))))))
    (let ((process (uiop:launch-program (list sb-ext:*runtime-pathname* "--noinform"
                                              "--non-interactive" "--load" (namestring script))
                                        :output :stream :error-output nil)))
      (loop for line = (read-line (uiop:process-info-output process) nil)
            until (or (null line) (search "ready" line)))
      process)))

(test crash-keeps-acknowledged-messages
  (with-store-directory (dir)
    (let* ((port (free-port))
           (process (start-broker-process port dir))
           (*port* port)
           (lock (bt:make-lock))
           (acked '()))
      (unwind-protect
           (progn
             (with-durable-client (sub "sub")
               (subscribe sub "c/#" :qos 1))
             (let ((threads
                     (loop for n below 4
                           collect (let ((n n))
                                     (bt:make-thread
                                      (lambda ()
                                        (ignore-errors
                                         (let ((c (make-client :host "127.0.0.1" :port port
                                                               :client-id (format nil "p~d" n))))
                                           (connect c)
                                           (loop for i from 0
                                                 do (let ((payload (format nil "~d-~d" n i)))
                                                      (publish c "c/t" payload :qos 1)
                                                      (bt:with-lock-held (lock)
                                                        (push payload acked))))))))))))
               (sleep 0.7)
               (uiop:run-program (list "kill" "-9" (princ-to-string
                                                    (uiop:process-info-pid process))))
               (mapc #'bt:join-thread threads)))
        (uiop:terminate-process process :urgent t)
        (uiop:wait-process process))
      (is (> (length acked) 20) "only ~d messages acknowledged" (length acked))
      (with-test-broker (:store (make-file-store (merge-pathnames "store/" dir)))
        (with-durable-client (sub "sub")
          (let* ((got (payloads (receive-all sub :max 1000000)))
                 (table (make-hash-table :test 'equal)))
            (dolist (p got) (setf (gethash p table) t))
            (let ((lost (remove-if (lambda (p) (gethash p table)) acked)))
              (is (null lost) "~d of ~d acknowledged messages lost, e.g. ~s"
                  (length lost) (length acked) (first lost)))))))))
