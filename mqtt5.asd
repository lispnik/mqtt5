;;;; mqtt5.asd
;;;;
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Copyright (C) 2026 Matthew Kennedy <burnsidemk@gmail.com>

(asdf:defsystem "mqtt5"
  :description "MQTT version 5 client and broker"
  :author "Matthew Kennedy <burnsidemk@gmail.com>"
  :license "MIT"
  :version "0.1.0"
  :depends-on ("usocket" "bordeaux-threads")
  :pathname "src/"
  :serial t
  :components ((:file "package")
               (:file "util")
               (:file "conditions")
               (:file "reason-codes")
               (:file "utf8")
               (:file "buffer")
               (:file "properties")
               (:file "packets")
               (:file "codec")
               (:file "topics")
               (:file "message")
               (:file "transport")
               (:file "websocket")
               (:file "proxy")
               (:file "store")
               (:file "client")
               (:file "client-persistence")
               (:file "broker")
               (:file "persistence")
               (:file "bridge"))
  :in-order-to ((test-op (test-op "mqtt5/tests"))))

(asdf:defsystem "mqtt5/cl+ssl"
  :description "TLS for mqtt5 using cl+ssl (OpenSSL)"
  :author "Matthew Kennedy <burnsidemk@gmail.com>"
  :license "MIT"
  :depends-on ("mqtt5" "cl+ssl")
  :pathname "src/tls/"
  :components ((:file "cl-plus-ssl")))

(asdf:defsystem "mqtt5/pure-tls"
  :description "TLS for mqtt5 using pure-tls (pure Common Lisp TLS 1.3)"
  :author "Matthew Kennedy <burnsidemk@gmail.com>"
  :license "MIT"
  :depends-on ("mqtt5" "pure-tls")
  :pathname "src/tls/"
  :components ((:file "pure-tls")))

(asdf:defsystem "mqtt5/tests"
  :description "Test suite for mqtt5"
  :author "Matthew Kennedy <burnsidemk@gmail.com>"
  :license "MIT"
  :depends-on ("mqtt5" "mqtt5/cl+ssl" "mqtt5/pure-tls" "fiveam")
  :pathname "tests/"
  :serial t
  :components ((:file "package")
               (:file "support")
               (:file "codec-tests")
               (:file "topic-tests")
               (:file "broker-tests")
               (:file "client-tests")
               (:file "tls-tests")
               (:file "interop-tests")
               (:file "websocket-tests")
               (:file "failover-proxy-tests")
               (:file "persistence-tests")
               (:file "redirect-tests")
               (:file "bridge-tests"))
  :perform (test-op (o c)
             (unless (uiop:symbol-call :mqtt5/tests :run-tests)
               (error "mqtt5 tests failed"))))
