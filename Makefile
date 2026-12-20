# Load .env if present so `make migrate` etc. pick up local overrides.
ifneq (,$(wildcard .env))
include .env
export
endif

.PHONY: help up down build migrate api dispatcher worker notifier admin tidy test

help:
	@echo "up/down    start/stop Postgres (5433) and Redis (6379) via docker compose"
	@echo "build      build bin/gateway"
	@echo "migrate    apply pending Postgres migrations"
	@echo "api|dispatcher|worker|notifier|admin  run a gateway subcommand"
	@echo "tidy       go mod tidy"
	@echo "test       go test ./..."

up:
	docker compose -f deploy/docker-compose.yml up -d --wait

down:
	docker compose -f deploy/docker-compose.yml down

build:
	go build -o bin/gateway ./cmd/gateway

migrate:
	go run ./cmd/gateway migrate

api:
	go run ./cmd/gateway api

dispatcher:
	go run ./cmd/gateway dispatcher

worker:
	go run ./cmd/gateway worker

notifier:
	go run ./cmd/gateway notifier

admin:
	go run ./cmd/gateway admin $(ARGS)

tidy:
	go mod tidy

test:
	go test ./...
