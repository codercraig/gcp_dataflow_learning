.PHONY: help start stop restart shell setup quickstart clean

help:
	@echo "Apache Beam Learning Environment"
	@echo ""
	@echo "Available commands:"
	@echo "  make start      - Start all services (Pub/Sub, GCS, Kafka)"
	@echo "  make stop       - Stop all services"
	@echo "  make restart    - Restart all services"
	@echo "  make shell      - Open a shell in the Beam dev container"
	@echo "  make setup      - Setup Pub/Sub and GCS for the first time"
	@echo "  make quickstart - Run setup and first examples"
	@echo "  make clean      - Stop services and remove data volumes"
	@echo "  make logs       - Show logs from all services"

start:
	@echo "Starting all services..."
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 5
	docker-compose ps

stop:
	@echo "Stopping all services..."
	docker-compose down

restart:
	@echo "Restarting all services..."
	docker-compose restart

shell:
	@echo "Opening shell in Beam development container..."
	docker-compose exec beam-dev bash

setup:
	@echo "Setting up Pub/Sub and GCS..."
	docker-compose exec beam-dev python scripts/setup_pubsub.py
	docker-compose exec beam-dev python scripts/setup_gcs.py

quickstart:
	@echo "Running quickstart..."
	docker-compose exec beam-dev bash scripts/quickstart.sh

clean:
	@echo "Cleaning up..."
	docker-compose down -v
	rm -rf data/output/*
	@echo "Clean complete!"

logs:
	docker-compose logs -f
