# retry-service

Service doc `send_failed`, chay backoff retry, va phat lai sang `send_retry` hoac `dead_letter`.

## Vai tro

- Consume `send_failed`
- Ap dung exponential backoff
- Phat `send_retry` neu con so lan thu lai
- Day message sang `dead_letter` neu vuot gioi han
- Expose `GET /health` va metrics endpoint

## Cau hinh

Doc bien moi truong tu file `.env` trong cung thu muc.

Quan trong:
- `PORT` mac dinh `3003`
- `KAFKA_BROKERS`
- `KAFKA_CLIENT_ID`
- `KAFKA_SEND_FAILED_TOPIC`
- `KAFKA_SEND_RETRY_TOPIC`
- `KAFKA_DEAD_LETTER_TOPIC`
- `RETRY_CONSUMER_GROUP_ID`
- `RETRY_MAX`
- `RETRY_BASE_MS`

Xem file mau: [retry-service/.env.example](./.env.example)

## Chay nhanh

```bash
cd d:/API/BT2/webhook-service/fb_api/services/retry-service
npm install
npm start
```

Health check:

```bash
curl http://localhost:3003/health
```

Metrics:

```bash
curl http://localhost:4003/metrics
```

## Ghi chu

- `node_modules/` va `.env` duoc bo qua trong [retry-service/.gitignore](./.gitignore)
- Service khong phu thuoc vao workspace root nua
