.PHONY: run worker retention test fmt

run:
	uvicorn docstream.app.main:app --reload

worker:
	python -m docstream.workers.runner

retention:
	python -m docstream.workers.retention

test:
	pytest

fmt:
	ruff check --fix . || true
