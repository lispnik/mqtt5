SBCL ?= sbcl

.PHONY: test examples

test:
	$(SBCL) --non-interactive \
	  --eval '(asdf:load-system "mqtt5/tests")' \
	  --eval '(uiop:quit (if (uiop:symbol-call :mqtt5/tests :run-tests) 0 1))'

EXAMPLES = pubsub subscriptions sessions request-response broker tls

examples:
	@for e in $(EXAMPLES); do \
	  echo "== examples/$$e.lisp"; \
	  $(SBCL) --noinform --non-interactive --load examples/$$e.lisp || exit 1; \
	done
