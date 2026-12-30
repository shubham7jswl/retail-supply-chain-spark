PROFILE ?= tiny
START   ?= 2026-01-01
DAYS    ?=
DATE    ?= 2026-01-14
FROM    ?= 2026-01-01
TO      ?= 2026-01-14
N       ?= 1
SCM      = uv run --env-file .env scm

.PHONY: up down test test-all seed emit run backfill lab

up:
	docker compose up -d --wait minio postgres
	docker compose run --rm minio-init

down:
	docker compose down

test:
	uv run pytest -m "not integration"

test-all:
	uv run --env-file .env pytest

seed:
	$(SCM) generate --profile $(PROFILE) --start $(START) $(if $(DAYS),--days $(DAYS))

emit:
	$(SCM) generate --profile $(PROFILE) --emit-day $(DATE)

run:
	$(SCM) run --date $(DATE)

backfill:
	$(SCM) backfill --from $(FROM) --to $(TO)

lab:
	uv run --env-file .env python labs/0$(N)_*.py $(ARGS)
