PYTHON ?= python
.PHONY: up models init-env test verify status stop demo
up models init-env test verify status stop demo:
	$(PYTHON) manage.py $@
