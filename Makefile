# From a checkout with flex installed in venv/ (see README.md, "work on it").
PYTHON := $(shell pwd)/venv/bin/python

.PHONY: test test-flexsql test-package test-pipeline parts

test:            # the unit tests: no model, no network
	$(PYTHON) -m pytest tests/ -q -m "not pipeline" --tb=short

test-flexsql:    # flexSQL's own
	cd flexsql && $(PYTHON) -m unittest discover -s tests

test-package:    # what a person installs: builds the package and looks inside
	$(PYTHON) -m pytest tests/test_package.py -q

test-pipeline:   # needs the embedding model in ~/.flex/models
	$(PYTHON) -m pytest tests/ -q -m pipeline --tb=short

parts:           # SQLite, its add-ons, Qdrant and the model, each checked against flexsql/PINS.txt
	$(PYTHON) flexsql/fetch_binaries.py
