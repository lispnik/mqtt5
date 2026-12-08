;;;; topics.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>
;;;;
;;;; Topic names, topic filters and matching (MQTT v5 section 4.7), shared
;;;; subscriptions (4.8.2), and a subscription trie for the broker.

(in-package #:mqtt5)

(defun split-topic (string)
  "Split STRING on #\\/ into a list of levels. Empty levels are preserved."
  (loop with start = 0
        for pos = (position #\/ string :start start)
        collect (subseq string start pos)
        while pos
        do (setf start (1+ pos))))

(defun valid-topic-name-p (topic)
  "A topic name is at least one character and contains no wildcards."
  (and (stringp topic)
       (plusp (length topic))
       (not (find #\+ topic))
       (not (find #\# topic))
       (not (find (code-char 0) topic))
       (<= (utf8-length topic) 65535)))

(defun valid-topic-filter-p (filter)
  "A topic filter is at least one character; '+' must occupy a whole level and
'#' must be the whole last level."
  (and (stringp filter)
       (plusp (length filter))
       (not (find (code-char 0) filter))
       (<= (utf8-length filter) 65535)
       (let ((levels (split-topic filter)))
         (loop for (level . rest) on levels
               always (cond ((string= level "#") (null rest))
                            ((string= level "+") t)
                            (t (and (not (find #\+ level)) (not (find #\# level)))))))))

(defun parse-shared-subscription (filter)
  "If FILTER is a shared subscription ($share/{ShareName}/{filter}), return the
share name and the underlying filter as two values. Returns NIL for ordinary
filters and :INVALID for a malformed shared subscription."
  (let ((prefix "$share/"))
    (when (and (>= (length filter) (length prefix))
               (string= prefix filter :end2 (length prefix)))
      (let* ((rest (subseq filter (length prefix)))
             (slash (position #\/ rest)))
        (if (and slash (plusp slash) (< (1+ slash) (length rest)))
            (let ((name (subseq rest 0 slash))
                  (sub (subseq rest (1+ slash))))
              (if (and (not (find #\+ name)) (not (find #\# name))
                       (valid-topic-filter-p sub))
                  (values name sub)
                  :invalid))
            :invalid)))))

(defun topic-matches-p (filter topic)
  "True if topic name TOPIC matches topic filter FILTER. Wildcards in the
first level do not match topics beginning with '$' (4.7.2)."
  (labels ((walk (fs ts first)
             (cond
               ((null fs) (null ts))
               ((string= (car fs) "#")
                (not (and first ts (dollar-p (car ts)))))
               ((null ts) nil)
               ((string= (car fs) "+")
                (and (not (and first (dollar-p (car ts))))
                     (walk (cdr fs) (cdr ts) nil)))
               (t (and (string= (car fs) (car ts))
                       (walk (cdr fs) (cdr ts) nil)))))
           (dollar-p (level)
             (and (plusp (length level)) (char= (char level 0) #\$))))
    (walk (split-topic filter) (split-topic topic) t)))

;;; ------------------------------------------------------------------
;;; Subscription trie. Each node maps a level string to a child node; "+" and
;;; "#" are ordinary keys. Nodes hold ordinary subscribers (client-id ->
;;; value) and shared subscribers (share-name -> (client-id -> value)).

(defstruct (tnode (:constructor make-tnode))
  (children (make-hash-table :test 'equal))
  (subscribers (make-hash-table :test 'equal))
  (shared (make-hash-table :test 'equal)))

(defun tnode-empty-p (node)
  (and (zerop (hash-table-count (tnode-children node)))
       (zerop (hash-table-count (tnode-subscribers node)))
       (zerop (hash-table-count (tnode-shared node)))))

(defun trie-node (root filter &key create)
  (let ((node root))
    (dolist (level (split-topic filter) node)
      (let ((child (gethash level (tnode-children node))))
        (unless child
          (if create
              (setf child (setf (gethash level (tnode-children node)) (make-tnode)))
              (return nil)))
        (setf node child)))))

(defun trie-insert (root filter client-id value &key share-name)
  (let ((node (trie-node root filter :create t)))
    (if share-name
        (let ((group (or (gethash share-name (tnode-shared node))
                         (setf (gethash share-name (tnode-shared node))
                               (make-hash-table :test 'equal)))))
          (setf (gethash client-id group) value))
        (setf (gethash client-id (tnode-subscribers node)) value))))

(defun trie-remove (root filter client-id &key share-name)
  "Remove a subscription; returns T if one existed. Prunes empty nodes."
  (let ((path (list root)) (node root) (levels (split-topic filter)) (found nil))
    (dolist (level levels)
      (setf node (gethash level (tnode-children node)))
      (unless node (return-from trie-remove nil))
      (push node path))
    (if share-name
        (let ((group (gethash share-name (tnode-shared node))))
          (when group
            (setf found (remhash client-id group))
            (when (zerop (hash-table-count group))
              (remhash share-name (tnode-shared node)))))
        (setf found (remhash client-id (tnode-subscribers node))))
    ;; prune
    (loop for (child parent) on path
          for level in (reverse levels)
          while parent
          do (if (tnode-empty-p child)
                 (remhash level (tnode-children parent))
                 (return)))
    found))

(defun trie-match (root topic)
  "Return two values: a list of (client-id . value) for ordinary subscribers
and a list of (share-key . group-hash-table) for shared groups, where share-key
is a cons (share-name . node) unique to the group's filter."
  (let ((plain '()) (shared '()))
    (labels ((collect (node)
               (maphash (lambda (cid v) (push (cons cid v) plain))
                        (tnode-subscribers node))
               (maphash (lambda (name group)
                          (push (cons (cons name node) group) shared))
                        (tnode-shared node)))
             (walk (node levels first)
               (let ((hash-child (gethash "#" (tnode-children node)))
                     (dollar (and first levels (plusp (length (car levels)))
                                  (char= (char (car levels) 0) #\$))))
                 (when (and hash-child (not dollar))
                   (collect hash-child))
                 (if (null levels)
                     (collect node)
                     (progn
                       (let ((exact (gethash (car levels) (tnode-children node))))
                         (when exact (walk exact (cdr levels) nil)))
                       (unless dollar
                         (let ((plus (gethash "+" (tnode-children node))))
                           (when plus (walk plus (cdr levels) nil)))))))))
      (walk root (split-topic topic) t))
    (values plain shared)))
