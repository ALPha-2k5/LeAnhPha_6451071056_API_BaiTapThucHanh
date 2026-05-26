# webhook-service Setup

## 1. Tao file env

```bash
cd d:/API/BT2/webhook-service/fb_api/services/webhook-service
copy .env.example .env
```

Cap nhat cac gia tri:
- `KAFKA_BROKERS`
- `FACEBOOK_APP_SECRET`
- `FACEBOOK_VERIFY_TOKEN`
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
curl http://localhost:3001/health
curl "http://localhost:3001/webhook?hub.mode=subscribe&hub.verify_token=test&hub.challenge=12345"
```
