.PHONY: install up down logs build ps test lint fmt clean

install:       ## Install the project with dev dependencies (editable)
	pip install -e ".[dev]"

up:            ## Build images and start the whole stack
	docker compose up --build -d

down:          ## Stop and remove containers
	docker compose down

clean:         ## Stop and remove containers + volumes (wipes Postgres data)
	docker compose down -v

logs:          ## Tail logs from app services
	docker compose logs -f producer consumer worker dashboard

ps:            ## Show service status
	docker compose ps

build:         ## Build the app image only
	docker compose build

test:          ## Run unit tests
	pytest -q

lint:          ## Lint with ruff
	ruff check .

fmt:           ## Auto-format with ruff
	ruff format .
