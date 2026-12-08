;;;; package.lisp
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(defpackage #:mqtt5
  (:use #:cl)
  (:export
   ;; Logging
   #:*log-function*
   ;; Conditions
   #:mqtt-error
   #:mqtt-protocol-violation
   #:malformed-packet
   #:protocol-error
   #:unsupported-protocol-version
   #:error-reason-code
   #:error-message
   #:connection-refused
   #:connection-lost
   #:disconnected-by-server
   #:not-connected
   #:mqtt-timeout
   #:operation-failed
   #:session-lost
   #:packet-too-large
   #:tls-backend-unavailable
   #:condition-reason-code
   #:condition-properties
   ;; Reason codes
   #:reason-code-description
   #:reason-code-error-p
   ;; UTF-8
   #:utf8-encode
   #:utf8-decode
   ;; Packets
   #:packet
   #:connect-packet #:connack-packet #:publish-packet #:puback-packet
   #:pubrec-packet #:pubrel-packet #:pubcomp-packet #:subscribe-packet
   #:suback-packet #:unsubscribe-packet #:unsuback-packet #:pingreq-packet
   #:pingresp-packet #:disconnect-packet #:auth-packet
   #:packet-properties #:packet-id #:packet-reason-code #:packet-reason-codes
   #:packet-topic #:packet-payload #:packet-qos #:packet-retain #:packet-dup
   #:packet-session-present #:packet-subscriptions #:packet-filters
   #:connect-protocol-name #:connect-protocol-level #:connect-clean-start
   #:connect-keep-alive #:connect-client-id #:connect-will-topic
   #:connect-will-payload #:connect-will-qos #:connect-will-retain
   #:connect-will-properties #:connect-username #:connect-password
   #:subscription #:make-subscription #:subscription-filter #:subscription-qos
   #:subscription-no-local #:subscription-retain-as-published
   #:subscription-retain-handling
   #:encode-packet #:decode-packet #:read-packet #:write-packet
   ;; Topics
   #:valid-topic-name-p
   #:valid-topic-filter-p
   #:topic-matches-p
   #:parse-shared-subscription
   ;; Messages
   #:message
   #:make-message
   #:message-topic
   #:message-payload
   #:message-payload-string
   #:message-qos
   #:message-retain
   #:message-dup
   #:message-properties
   #:message-property
   #:message-user-properties
   ;; TLS
   #:tls-options
   #:make-tls-options
   #:*default-tls-backend*
   #:register-tls-backend
   #:available-tls-backends
   ;; Client
   #:client
   #:make-client
   #:connect
   #:disconnect
   #:connectedp
   #:publish
   #:subscribe
   #:unsubscribe
   #:receive-message
   #:request
   #:reauthenticate
   #:with-client
   #:client-client-id
   #:client-session-present
   #:client-connack-properties
   #:client-server-property
   ;; Broker
   #:broker
   #:make-broker
   #:start-broker
   #:stop-broker
   #:with-broker
   #:broker-listener-port
   #:broker-retained-count
   #:broker-session-count
   #:broker-publish))
