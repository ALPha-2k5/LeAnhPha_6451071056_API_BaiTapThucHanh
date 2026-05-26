# backend-api

REST API xu ly cac command tu `core-service` va `retry-service`, goi Facebook Graph API, va cong hien health/metrics endpoint.

## Vai tro

- Nhan `reply_commands` va `send_retry` tu Kafka
- Goi Facebook Graph API de hide, reply, hoac ban user
- Phat `send_failed` hoac `dead_letter` khi co loi
- Expose `GET /health`

## Cau hinh

Doc bien moi truong tu file `.env` trong cung thu muc.

Quan trong:
- `PORT` mac dinh `3000`
- `KAFKA_BROKERS`
- `KAFKA_CLIENT_ID`
- `KAFKA_REPLY_COMMANDS_TOPIC`
- `KAFKA_SEND_RETRY_TOPIC`
- `KAFKA_SEND_FAILED_TOPIC`
- `KAFKA_DEAD_LETTER_TOPIC`
- `KAFKA_BACKEND_CONSUMER_GROUP_ID`
- `REDIS_URL`
- `FACEBOOK_PAGE_ACCESS_TOKEN`
- `FACEBOOK_GRAPH_VERSION`

Xem file mau: [backend-api/.env.example](./.env.example)

## Chay nhanh

```bash
cd d:/API/BT2/webhook-service/fb_api/services/backend-api
npm install
npm start
```

Health check:

```bash
curl http://localhost:3000/health
```

## Ghi chu

- `node_modules/` va `.env` duoc bo qua trong [backend-api/.gitignore](./.gitignore)
- Service khong phu thuoc vao workspace root nua
