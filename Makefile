SBCL ?= sbcl
# The suite runs many brokers, large payloads and concurrent TLS handshakes
# (pure-tls signs with Lisp bignums, which conses heavily). SBCL's default
# 1 GB heap left too little room for the copying collector on CI.
TEST_HEAP ?= 4096

.PHONY: test examples fuzz bench

test:
	$(SBCL) --dynamic-space-size $(TEST_HEAP) --non-interactive \
	  --eval '(asdf:load-system "mqtt5/tests")' \
	  --eval '(uiop:quit (if (uiop:symbol-call :mqtt5/tests :run-tests) 0 1))'

EXAMPLES = pubsub subscriptions sessions request-response broker tls websocket persistence bridge

examples:
	@for e in $(EXAMPLES); do \
	  echo "== examples/$$e.lisp"; \
	  $(SBCL) --noinform --non-interactive --load examples/$$e.lisp || exit 1; \
	done

# Codec and broker fuzzing; slower than `make test`. Settings come from the
# environment: FUZZ_CODEC (inputs), FUZZ_BROKER (sessions), FUZZ_SEED.
fuzz:
	$(SBCL) --non-interactive --load tests/fuzz.lisp

# Broker benchmarks (well under a minute). Settings come from the environment;
# see bench/broker-bench.lisp.
bench:
	$(SBCL) --dynamic-space-size $(TEST_HEAP) --non-interactive --load bench/broker-bench.lisp
