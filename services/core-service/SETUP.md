# core-service Setup

## 1. Tao file env

```bash
cd d:/API/BT2/webhook-service/fb_api/services/core-service
copy .env.example .env
```

Cap nhat cac gia tri:
- `KAFKA_BROKERS`
- `REDIS_URL`
- `OPENAI_API_KEY`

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
curl http://localhost:3002/health
curl http://localhost:4002/metrics
```
