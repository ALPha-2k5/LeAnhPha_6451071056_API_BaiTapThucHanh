# core-service

Consumer xu ly `raw_events` tu Kafka, chay heuristics/AI classification, tao command cho `backend-api`, va luu trang thai trong Redis.

## Vai tro

- Consume `raw_events`
- Chay spam heuristics va AI classification
- Phat `reply_commands` sang Kafka
- Cap nhat blacklist/duplication state trong Redis
- Expose `GET /health` va metrics endpoint

## Cau hinh

Doc bien moi truong tu file `.env` trong cung thu muc.

Quan trong:
- `PORT` mac dinh `3002`
- `KAFKA_BROKERS`
- `KAFKA_CLIENT_ID`
- `KAFKA_RAW_EVENTS_TOPIC`
- `KAFKA_REPLY_COMMANDS_TOPIC`
- `KAFKA_PROCESSED_EVENTS_TOPIC`
- `KAFKA_CONSUMER_GROUP_ID`
- `REDIS_URL`
- `OPENAI_API_KEY`
- `CORE_CONCURRENCY`
- `CORE_PAUSE_QUEUE`

Xem file mau: [core-service/.env.example](./.env.example)

## Chay nhanh

```bash
cd d:/API/BT2/webhook-service/fb_api/services/core-service
npm install
npm start
```

Health check:

```bash
curl http://localhost:3002/health
```

Metrics:

```bash
curl http://localhost:4002/metrics
```

## Ghi chu

- `node_modules/` va `.env` duoc bo qua trong [core-service/.gitignore](./.gitignore)
- Service khong phu thuoc vao workspace root nua
