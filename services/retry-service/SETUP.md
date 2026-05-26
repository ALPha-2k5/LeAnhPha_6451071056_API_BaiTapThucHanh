# retry-service Setup

## 1. Tao file env

```bash
cd d:/API/BT2/webhook-service/fb_api/services/retry-service
copy .env.example .env
```

Cap nhat cac gia tri:
- `KAFKA_BROKERS`
- `RETRY_CONSUMER_GROUP_ID`
- `RETRY_MAX`
- `RETRY_BASE_MS`

## 2. Cai dependencies

```bash
npm install
```

## 3. Chay service

```bash
npm start
```

## 4. Kiem tra

```bash
curl http://localhost:3003/health
curl http://localhost:4003/metrics
```
