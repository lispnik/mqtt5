;;;; package.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(defpackage #:mqtt5/tests
  (:use #:cl #:fiveam #:mqtt5)
  (:import-from #:mqtt5
                #:encode-packet #:decode-packet-octets #:make-obuf #:put-varint
                #:obuf-octets #:make-ibuf #:get-varint #:varint-size
                #:make-tnode #:trie-insert #:trie-remove #:trie-match #:tnode-empty-p
                #:client-transport #:transport-io-mode #:transport-shutdown
                #:broker-connections #:conn-client-id #:conn-transport
                #:with-broker-lock #:parse-server-reference
                #:client-effective-port #:conn-outbox #:mailbox-count
                #:broker-pending-count #:make-tls-socket-transport
                #:transport-read-packet #:transport-send-packet #:transport-close
                #:sha1 #:base64-encode #:websocket-accept-key #:read-http-head
                #:websocket-stream #:parse-mqtt-url)
  (:export #:run-tests))

(in-package #:mqtt5/tests)

(def-suite mqtt5 :description "All mqtt5 tests")
