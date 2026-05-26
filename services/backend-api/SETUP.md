# backend-api Setup

## 1. Tao file env

```bash
cd d:/API/BT2/webhook-service/fb_api/services/backend-api
copy .env.example .env
```

Cap nhat cac gia tri:
- `KAFKA_BROKERS`
- `REDIS_URL`
- `FACEBOOK_PAGE_ACCESS_TOKEN`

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
curl http://localhost:3000/health
```
