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

;;; Matching and the trie are iterative: a topic may have tens of thousands
;;; of levels (one per byte of a 65535-byte name), too many to recurse over.

(defun topic-level-count (topic)
  "The number of levels in a topic name or filter."
  (1+ (count #\/ topic)))

(defun dollar-level-p (level)
  (and (plusp (length level)) (char= (char level 0) #\$)))

(defun topic-matches-p (filter topic)
  "True if topic name TOPIC matches topic filter FILTER. Wildcards in the
first level do not match topics beginning with '$' (4.7.2)."
  (loop for fs = (split-topic filter) then (cdr fs)
        for ts = (split-topic topic) then (cdr ts)
        for first = t then nil
        do (cond
             ((null fs) (return (null ts)))
             ((string= (car fs) "#")
              (return (not (and first ts (dollar-level-p (car ts))))))
             ((null ts) (return nil))
             ((string= (car fs) "+")
              (when (and first (dollar-level-p (car ts))) (return nil)))
             ((string/= (car fs) (car ts)) (return nil)))))

;;; ------------------------------------------------------------------
;;; Subscription trie. Each node maps a level string to a child node; "+" and
;;; "#" are ordinary keys. Nodes hold ordinary subscribers (client-id ->
;;; value) and shared subscribers (share-name -> (client-id -> value)). The
;;; tables are made when first needed, so the inner nodes of a long filter
;;; cost one table each rather than three.

(defstruct (tnode (:constructor make-tnode))
  (children nil)
  (subscribers nil)
  (shared nil))

(defun table-empty-p (table)
  (or (null table) (zerop (hash-table-count table))))

(defun tnode-empty-p (node)
  (and (table-empty-p (tnode-children node))
       (table-empty-p (tnode-subscribers node))
       (table-empty-p (tnode-shared node))))

(defmacro ensure-table (place)
  `(or ,place (setf ,place (make-hash-table :test 'equal))))

(defun tnode-child (node level)
  (let ((children (tnode-children node)))
    (and children (gethash level children))))

(defun trie-node (root filter &key create)
  (let ((node root))
    (dolist (level (split-topic filter) node)
      (let ((child (tnode-child node level)))
        (unless child
          (if create
              (setf child (setf (gethash level (ensure-table (tnode-children node)))
                                (make-tnode)))
              (return nil)))
        (setf node child)))))

(defun trie-insert (root filter client-id value &key share-name)
  (let ((node (trie-node root filter :create t)))
    (if share-name
        (let ((group (or (gethash share-name (ensure-table (tnode-shared node)))
                         (setf (gethash share-name (tnode-shared node))
                               (make-hash-table :test 'equal)))))
          (setf (gethash client-id group) value))
        (setf (gethash client-id (ensure-table (tnode-subscribers node))) value))))

(defun trie-remove (root filter client-id &key share-name)
  "Remove a subscription; returns T if one existed. Prunes empty nodes."
  (let ((path (list root)) (node root) (levels (split-topic filter)) (found nil))
    (dolist (level levels)
      (setf node (tnode-child node level))
      (unless node (return-from trie-remove nil))
      (push node path))
    (if share-name
        (let ((group (and (tnode-shared node) (gethash share-name (tnode-shared node)))))
          (when group
            (setf found (remhash client-id group))
            (when (zerop (hash-table-count group))
              (remhash share-name (tnode-shared node)))))
        (setf found (and (tnode-subscribers node)
                         (remhash client-id (tnode-subscribers node)))))
    ;; prune
    (loop for (child parent) on path
          for level in (reverse levels)
          while parent
          do (if (tnode-empty-p child)
                 (remhash level (tnode-children parent))
                 (return)))
    found))

(defun trie-match (root topic)
  "Return three values: a list of (client-id . value) for ordinary subscribers,
a list of (share-key . group-hash-table) for shared groups, where share-key
is a cons (share-name . node) unique to the group's filter, and the number of
nodes the ordinary subscribers came from. A client appears more than once in
the first list only if that number is more than one."
  (let ((plain '()) (shared '()) (plain-nodes 0)
        ;; Pending (node levels first) states. Each trie node is reached by
        ;; one path only, so this visits each node at most once.
        (pending (list (list root (split-topic topic) t))))
    (flet ((collect (node)
             (unless (table-empty-p (tnode-subscribers node))
               (incf plain-nodes)
               (maphash (lambda (cid v) (push (cons cid v) plain))
                        (tnode-subscribers node)))
             (when (tnode-shared node)
               (maphash (lambda (name group)
                          (push (cons (cons name node) group) shared))
                        (tnode-shared node)))))
      (loop while pending
            do (destructuring-bind (node levels first) (pop pending)
                 (let ((hash-child (tnode-child node "#"))
                       (dollar (and first levels (dollar-level-p (car levels)))))
                   (when (and hash-child (not dollar))
                     (collect hash-child))
                   (if (null levels)
                       (collect node)
                       (let ((exact (tnode-child node (car levels)))
                             (plus (and (not dollar) (tnode-child node "+"))))
                         (when plus (push (list plus (cdr levels) nil) pending))
                         (when exact (push (list exact (cdr levels) nil) pending))))))))
    (values plain shared plain-nodes)))
