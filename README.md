# Analytics Service (port 8088)

Consomme les événements des autres services depuis Kafka, les historise (PostgreSQL) et permet de les rejouer.

## Contrat des événements
Enveloppe : `{event_id, event_type, event_version, occurred_at, data}`.
Le format plat du Catalogue (`eventType`, `productId`, ...) est aussi accepté.
Topics : voir `app/config.py`. Messages invalides : `analytics.dlq.v1`.

## API
- `GET /health`
- `GET /api/analytics/summary`
- `GET /api/analytics/events?event_type=&topic=&limit=`
- `POST /api/analytics/replay` (en-tête `X-Admin-Key`)

## Lancer
Kafka commun d'abord, puis `docker compose up -d --build`.
Tests : `python -m unittest discover -s tests -v`

## Limites
Le replay reconstruit la base à partir de ce que Kafka conserve encore (7 à 30 jours ici).
Les producteurs Orders, Payment et Shipping vers Kafka restent à ajouter.

## PostgreSQL (avant docker compose up)
`docker run -d --name analytics-db --network msoa-events -e POSTGRES_PASSWORD=msoa -e POSTGRES_DB=analytics -v analytics-pgdata:/var/lib/postgresql/data postgres:16`
