;;;; topic-tests.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(in-package #:mqtt5/tests)

(def-suite topics :in mqtt5 :description "Topic names, filters and matching")
(in-suite topics)

(test topic-names
  (dolist (ok '("a" "/" "a/b" "/finance" "sport/tennis/player1" "$SYS/broker" "a//b"))
    (is (valid-topic-name-p ok) "~s should be valid" ok))
  (dolist (bad '("" "a/+" "#" "a/#" "sport+"))
    (is (not (valid-topic-name-p bad)) "~s should be invalid" bad)))

(test topic-filters
  (dolist (ok '("#" "+" "a/#" "a/+/b" "+/+" "/+" "sport/tennis/#" "$SYS/#" "a//b"))
    (is (valid-topic-filter-p ok) "~s should be valid" ok))
  (dolist (bad '("" "a#" "a/#/b" "sport+" "a/b+" "#/a" "a/##"))
    (is (not (valid-topic-filter-p bad)) "~s should be invalid" bad)))

(test matching
  ;; Examples from 4.7.1 and 4.7.2.
  (loop for (filter topic expected) in
        '(("sport/tennis/player1/#" "sport/tennis/player1" t)
          ("sport/tennis/player1/#" "sport/tennis/player1/ranking" t)
          ("sport/tennis/player1/#" "sport/tennis/player1/score/wimbledon" t)
          ("sport/#" "sport" t)
          ("#" "anything/at/all" t)
          ("sport/tennis/+" "sport/tennis/player1" t)
          ("sport/tennis/+" "sport/tennis/player1/ranking" nil)
          ("sport/+" "sport" nil)
          ("sport/+" "sport/" t)
          ("+/+" "/finance" t)
          ("/+" "/finance" t)
          ("+" "/finance" nil)
          ("#" "$SYS/broker" nil)
          ("+/monitor/Clients" "$SYS/monitor/Clients" nil)
          ("$SYS/#" "$SYS/monitor/Clients" t)
          ("$SYS/monitor/+" "$SYS/monitor/Clients" t)
          ("a/b" "a/b" t)
          ("a/b" "a/B" nil)
          ("a/+/c" "a//c" t))
        do (is (eq expected (topic-matches-p filter topic))
               "~s vs ~s should be ~a" filter topic expected)))

(test shared-subscriptions
  (is (equal '("g" "a/b") (multiple-value-list (parse-shared-subscription "$share/g/a/b"))))
  (is (equal '("consumer1" "#") (multiple-value-list (parse-shared-subscription "$share/consumer1/#"))))
  (is (null (parse-shared-subscription "a/b")))
  (is (null (parse-shared-subscription "$SYS/x")))
  (dolist (bad '("$share/g" "$share//a" "$share/g/" "$share/g+/a" "$share/g/a#"))
    (is (eq :invalid (parse-shared-subscription bad)) "~s should be invalid" bad)))

(test trie
  (let ((root (make-tnode)))
    (trie-insert root "a/+" "c1" :x)
    (trie-insert root "a/b" "c2" :y)
    (trie-insert root "#" "c3" :z)
    (trie-insert root "a/#" "c4" :w)
    (trie-insert root "a/b" "c5" :s :share-name "g")
    (flet ((ids (topic) (sort (mapcar #'car (trie-match root topic)) #'string<)))
      (is (equal '("c1" "c2" "c3" "c4") (ids "a/b")))
      (is (equal '("c3" "c4") (ids "a")))
      (is (equal '("c1" "c3" "c4") (ids "a/c")))
      (is (equal '() (ids "$SYS/a")))
      (is (= 1 (length (nth-value 1 (trie-match root "a/b")))))
      ;; The nodes ordinary subscribers came from: one means no client
      ;; can appear twice. Shared groups do not count.
      (is (= 4 (nth-value 2 (trie-match root "a/b"))))
      (is (= 1 (nth-value 2 (trie-match root "x"))))
      (is (= 0 (nth-value 2 (trie-match root "$SYS/a"))))
      (is (trie-remove root "a/+" "c1"))
      (is (not (trie-remove root "a/+" "c1")))
      (is (equal '("c2" "c3" "c4") (ids "a/b")))
      (trie-remove root "a/b" "c2")
      (trie-remove root "#" "c3")
      (trie-remove root "a/#" "c4")
      (trie-remove root "a/b" "c5" :share-name "g")
      (is (tnode-empty-p root) "trie prunes empty nodes"))))

(test deep-topic-matching
  ;; Matching is iterative; a 65535-byte topic name can have 32768 levels.
  (let ((topic (format nil "~{~a~^/~}" (loop repeat 32768 collect "a")))
        (root (make-tnode)))
    (is-true (topic-matches-p topic topic))
    (is-true (topic-matches-p (concatenate 'string (subseq topic 0 (- (length topic) 1)) "+") topic))
    (is-false (topic-matches-p topic (concatenate 'string topic "/b")))
    (trie-insert root topic "c" 1)
    (trie-insert root "a/+/#" "d" 2)
    (is (equal '("c" "d") (sort (mapcar #'car (trie-match root topic)) #'string<)))
    (is-true (trie-remove root topic "c"))
    (is (equal '("d") (mapcar #'car (trie-match root topic))))))
