COMPOSE = docker compose --env-file deploy/.env -f deploy/docker-compose.yml
PYTHON ?= $(or $(firstword $(wildcard $(addsuffix /bin/python,$(VIRTUAL_ENV) .venv build/test-venv))),python3)
.PHONY: test-reset test-fresh test-clean init up down reset migrate bootstrap seed logs test test-go test-python test-integration test-outage poc
init:
	node deploy/init.mjs
up: init
	$(COMPOSE) up --build -d --wait
# reset is explicitly destructive; run it only to discard the local stack's data.
reset:
	$(COMPOSE) down -v

down:
	$(COMPOSE) down
migrate:
	$(COMPOSE) run --rm busctl migrate
bootstrap:
	$(COMPOSE) run --rm busctl bootstrap
seed:
	mkdir -p build
	umask 077; $(COMPOSE) exec -T registryd /app/busctl seed-dev > build/dev-credentials.tmp && mv build/dev-credentials.tmp build/dev-credentials.json
logs:
	$(COMPOSE) logs -f
test: test-go test-python
test-go:
	cd registry && go test -count=1 ./...
test-python:
	$(PYTHON) -m pytest sdk/python/tests -q
test-integration:
	AGENTBUS_INTEGRATION=1 $(PYTHON) -m pytest tests/integration -q
test-outage:
	AGENTBUS_INTEGRATION=1 AGENTBUS_OUTAGE_TEST=1 $(PYTHON) -m pytest tests/integration/test_outage.py -q
poc:
	PYTHONPATH=sdk/python $(PYTHON) examples/poc/demo.py

# These targets use the isolated agentbus-test Compose project.
test-reset:
	$(PYTHON) scripts/testenv.py reset
test-fresh:
	$(PYTHON) scripts/testenv.py test
test-clean:
	$(PYTHON) scripts/testenv.py clean
