PYTHON ?= python3

.PHONY: test smoke determinism

test:
	$(PYTHON) -m unittest discover -s tests -v

smoke:
	$(PYTHON) -m anpa.demo --topology grid --nodes 10 --seed 1 --log-level info --log-format text

determinism:
	$(PYTHON) -m anpa.demo --topology rgg --nodes 10 --seed 42 --loss 0.01 --log-level debug --log-format jsonl > run1.jsonl
	$(PYTHON) -m anpa.demo --topology rgg --nodes 10 --seed 42 --loss 0.01 --log-level debug --log-format jsonl > run2.jsonl
	sha256sum run1.jsonl run2.jsonl
	cmp -s run1.jsonl run2.jsonl
	rm -f run1.jsonl run2.jsonl