SBCL ?= sbcl

.PHONY: test

test:
	$(SBCL) --non-interactive \
	  --eval '(asdf:load-system "mqtt5/tests")' \
	  --eval '(uiop:quit (if (uiop:symbol-call :mqtt5/tests :run-tests) 0 1))'
