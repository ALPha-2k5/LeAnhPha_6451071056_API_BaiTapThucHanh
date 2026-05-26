# webhook-service

Service nhan webhook tu Facebook, xac thuc request, normalize payload va day vao Kafka topic `raw_events`.

## 1. Chuan bi

Yeu cau:
- Node.js 20+
- Kafka broker (mac dinh: `localhost:9092`)

Neu chua co Kafka local, chay nhanh bang Docker:

```bash
docker compose -f ../../monitoring/docker-compose.kafka.yml up -d
```

Neu image Kafka khong pull duoc do mirror/registry, hay cap nhat Docker Desktop va thu lai voi internet on dinh.

Tao file `.env` tu `.env.example` va cap nhat gia tri:

```bash
cp .env.example .env
```

## 2. Cai dependencies

```bash
cd services/webhook-service
npm install
```

## 3. Chay service

```bash
# trong services/webhook-service
npm start
```

Hoac neu dang o thu muc service:

```bash
npm start
```

Service chay tai port `3001` (co the thay doi bang bien `PORT`).

## 4. Endpoint

### GET /webhook
Dung cho Facebook webhook verification:
- `hub.mode`
- `hub.verify_token`
- `hub.challenge`

Neu `hub.verify_token` trung voi `FACEBOOK_VERIFY_TOKEN`, service tra lai `hub.challenge`.

### POST /webhook
Nhan su kien tu Facebook:
- Validate header `x-hub-signature-256` bang `FACEBOOK_APP_SECRET`
- Parse payload
- Normalize ve schema chuan (comment/message)
- Publish vao Kafka topic `raw_events`

## 5. Schema normalize (raw_events)

Moi event publish vao Kafka theo schema:

```json
{
  "schema_version": "1.0",
  "source": "facebook",
  "event_type": "comment | message",
  "occurred_at": "ISO8601",
  "received_at": "ISO8601",
  "page_id": "string|null",
  "actor_id": "string|null",
  "conversation_id": "string|null",
  "object_id": "string|null",
  "text": "string|null",
  "raw": {}
}
```

## 6. Dang ky Facebook Comment Webhook

Trong Meta App Dashboard:
1. Vao Product `Webhooks`.
2. Chon object `Page`.
3. Dat callback URL: `https://<your-domain>/webhook`.
4. Dat verify token trung voi `FACEBOOK_VERIFY_TOKEN`.
5. Subscribe field lien quan den comment (thuong la `feed`) de nhan comment event.
6. Dam bao Page da cap quyen va app co quyen can thiet.

## 7. Test local

Kiem tra health:

```bash
curl http://localhost:3001/health
```

Kiem tra webhook verification:

```bash
curl "http://localhost:3001/webhook?hub.mode=subscribe&hub.verify_token=replace_with_webhook_verify_token&hub.challenge=12345"
```

Khi ban comment vao bai viet cua Page, Facebook se gui webhook ve `/webhook`. Event sau do se duoc normalize va day vao Kafka topic `raw_events`.

## 8. Test end-to-end (Kafka consumer)

Chay consumer test trong terminal rieng:

```bash
cd ../core-service
npm start
```

Sau do, mo terminal khac va gui webhook event test:

```bash
curl -X POST http://localhost:3001/webhook \
  -H "Content-Type: application/json" \
  -H "x-hub-signature-256: sha256=abc123" \
  -d '{
    "object":"page",
    "entry":[
      {
        "id":"123",
        "time":1234567890,
        "changes":[
          {
            "value":{
              "from":{"id":"user123"},
              "comment_id":"comment123",
              "post_id":"post123",
              "message":"Hello world!",
              "item":"comment",
              "created_time":1234567890
            },
            "field":"feed"
          }
        ]
      }
    ]
  }'
```

Trong consumer.test.js window, ban se thay event duoc normalized va in ra (schema chuẩn từ raw_events topic).

## 9. Test webhook local co ky signature

Neu muon test nhanh webhook ma khong can comment Facebook that, chay script mo phong webhook sau khi service da start:

```bash
npm run test:webhook
```

Script nay se:
- Tao payload comment sample
- Ky `x-hub-signature-256` bang `FACEBOOK_APP_SECRET`
- POST den `http://localhost:3001/webhook`

Ban co the doi URL hoac message:

```bash
node src/testWebhook.js --url http://localhost:3001/webhook --message "Shop giá bao nhiêu?"
```

Neu webhook service va Kafka dang chay dung, ban se nhan response `accepted: true` va consumer se xu ly event ngay.
