COMPOSE ?= docker compose
REDPANDA_IMG ?= redpandadata/redpanda:v26.2.2
NET ?= realtime-retail_default

.PHONY: help up down restart spark ps logs build test verify topics consume-dlq consume-late backfill api-docs

help:
	@echo "Targets:"
	@echo "  up            build + start the whole platform"
	@echo "  down          stop and remove containers (volumes kept)"
	@echo "  restart       stop + start without removing volumes"
	@echo "  spark         restart the Spark pipeline container"
	@echo "  ps            container status"
	@echo "  logs          follow all logs"
	@echo "  test          run the pytest suite (no Docker needed)"
	@echo "  verify        health-check every service"
	@echo "  topics        list Kafka topics"
	@echo "  consume-dlq   tail the dead-letter topic"
	@echo "  consume-late  tail the late-events topic"
	@echo "  backfill      recompute window metrics from raw + late events"
	@echo "  api-docs      open the FastAPI docs URL"

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

restart:
	$(COMPOSE) restart

spark:
	$(COMPOSE) restart spark

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

test:
	python3 -m pytest tests -q

verify:
	bash scripts/verify.sh

topics:
	docker run --rm --network $(NET) --entrypoint /bin/sh $(REDPANDA_IMG) -c "rpk topic list --brokers kafka:9092"

consume-dlq:
	docker run --rm --network $(NET) --entrypoint /bin/sh $(REDPANDA_IMG) -c "rpk topic consume retail.transactions.dlq --brokers kafka:9092 -o -20 -n 20 -f '%k %v\n'"

consume-late:
	docker run --rm --network $(NET) --entrypoint /bin/sh $(REDPANDA_IMG) -c "rpk topic consume retail.transactions.late --brokers kafka:9092 -o -20 -n 20 -f '%k %v\n'"

backfill:
	$(COMPOSE) --profile tools run --rm backfill

api-docs:
	@echo "http://localhost:8000/docs"
