SHELL := /bin/bash
include .env
export

COMPOSE := docker compose --env-file $(CURDIR)/.env -p tbsync \
  -f compose/docker-compose.cloud.yml \
  -f compose/docker-compose.edge.yml \
  -f compose/docker-compose.proxy.yml \
  -f compose/docker-compose.sim.yml \
  -f compose/docker-compose.monitoring.yml

DEBUG_OVERLAY := -f compose/docker-compose.debug.yml

.PHONY: build build-cloud build-edge install up up-debug seed load load-stop \
        outage-a outage-a-infra outage-b outage-c repro verify inspect \
        logs ps down clean

## --- build ---------------------------------------------------------------
build: build-cloud build-edge

build-cloud:
	./scripts/build-cloud.sh

build-edge:
	./scripts/build-edge.sh

## --- lifecycle -----------------------------------------------------------
install:  ## one-time DB schema install (cloud + edge)
	$(COMPOSE) up -d postgres edge-postgres kafka edge-kafka zookeeper edge-zookeeper valkey
	sleep 10
	$(COMPOSE) run --no-deps --rm -e INSTALL_TB=true -e LOAD_DEMO=true tb-core1
	$(COMPOSE) run --no-deps --rm -e INSTALL_TB_EDGE=true tb-edge

up:
	$(COMPOSE) up -d
	./scripts/toxiproxy-init.sh
	./scripts/wait-healthy.sh

up-debug:
	$(COMPOSE) $(DEBUG_OVERLAY) up -d
	./scripts/toxiproxy-init.sh
	./scripts/wait-healthy.sh

seed:
	$(COMPOSE) run --rm seed
	./scripts/wait-healthy.sh

load:
	$(COMPOSE) --profile sim up -d sim-cloud sim-edge

load-stop:
	$(COMPOSE) --profile sim stop sim-cloud sim-edge

## --- scenarios -----------------------------------------------------------
outage-a:
	./scripts/outage-a-upgrade.sh

outage-a-infra:
	./scripts/outage-a-upgrade.sh --with-infra

outage-b:
	./scripts/outage-b-netcut.sh

outage-c:
	./scripts/outage-c-rolling.sh

repro: ## field scenario: accumulate under WAN cut, then full restart during backlog delivery
	SETTLE_SECONDS=30 ./scripts/outage-b-netcut.sh
	./scripts/outage-a-upgrade.sh
	$(MAKE) verify

verify:
	$(COMPOSE) run --rm verify

inspect:
	./scripts/inspect-state.sh manual

## --- ops -----------------------------------------------------------------
logs:  ## make logs SVC=tb-core1
	$(COMPOSE) logs -f --tail 200 $(SVC)

ps:
	$(COMPOSE) ps

down:
	$(COMPOSE) --profile sim --profile tools down

clean:  ## destroy everything incl. volumes and state
	$(COMPOSE) --profile sim --profile tools down -v
	rm -rf state/*.ndjson state/devices.json
