.PHONY: up down logs ps test clean

up:
	docker compose up -d --build

down:
	docker compose down

clean:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f iot-producer iot-consumer

test:
	python3 -m unittest discover -s tests -v
