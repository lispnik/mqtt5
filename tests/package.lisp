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
                #:broker-connections #:conn-client-id #:conn-keep-alive #:conn-transport
                #:with-broker-lock #:parse-server-reference
                #:client-effective-port #:conn-outbox #:mailbox-count
                #:broker-pending-count #:make-tls-socket-transport
                #:transport-read-packet #:transport-send-packet #:transport-close
                #:sha1 #:base64-encode #:websocket-accept-key #:read-http-head
                #:websocket-stream #:parse-mqtt-url #:websocket-server-handshake
                #:crc32 #:frame-record #:parse-record-file #:load-broker-state
                #:broker-sessions #:broker-retained
                #:session-client-id #:session-expiry-interval #:session-will
                #:session-will-delay #:session-subscriptions #:session-inbound-qos2
                #:session-inflight #:session-pending #:session-logged
                #:sub-entry-subscription #:sub-entry-filter #:sub-entry-share-name
                #:sub-entry-identifier #:subscription-qos #:subscription-no-local
                #:subscription-retain-as-published #:subscription-retain-handling
                #:delivery-packet-id #:delivery-state #:delivery-qos #:delivery-retain
                #:delivery-sub-ids #:delivery-stored #:delivery-seq
                #:stored-message-message #:stored-message-origin
                #:stored-message-expires-at #:stored-message-id #:stored-message-refs
                #:snapshot-records #:message-from-publish
                #:transport-peer-certificate #:tls-options-certificate
                #:parse-proxy-url #:environment-proxy)
  (:export #:run-tests))

(in-package #:mqtt5/tests)

(def-suite mqtt5 :description "All mqtt5 tests")
