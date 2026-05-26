const express = require("express");
const rateLimit = require("express-rate-limit");
const { config } = require("./config");
const { verifyFacebookSignature, verifyWebhookHandshake } = require("./facebook");
const { normalizeFacebookPayload } = require("./normalize");
const { createKafkaPublisher } = require("./kafka");

async function start() {
  const app = express();
  let kafkaReady = false;
  let kafkaRetryTimer = null;

  const publisher = createKafkaPublisher({
    brokers: config.kafka.brokers,
    clientId: config.kafka.clientId,
    topic: config.kafka.rawEventsTopic,
    loggerLevel: config.logLevel
  });

  async function connectPublisherWithRetry() {
    try {
      await publisher.connect();
      kafkaReady = true;
      // eslint-disable-next-line no-console
      console.log("Kafka publisher connected");
    } catch (error) {
      kafkaReady = false;
      // eslint-disable-next-line no-console
      console.error("Kafka publisher connect failed, retrying in 5s", error.message);
      kafkaRetryTimer = setTimeout(() => {
        kafkaRetryTimer = null;
        connectPublisherWithRetry();
      }, 5000);
    }
  }
  app.set('trust proxy', 1);
  app.use(express.json({
  verify: (req, _res, buf, encoding) => {
    // Đảm bảo rawBody luôn là Buffer gốc
    if (buf && buf.length) {
      req.rawBody = buf; // buf ở đây là raw Buffer, KHÔNG parse lại
    }
  }
}));

  // Rate limiting middleware
  const webhookLimiter = rateLimit({
    windowMs: 60 * 1000, // 1 minute
    max: 100, // max 100 requests per minute per IP
    message: { error: 'Too many webhook requests, please try again later' },
    standardHeaders: true,
    legacyHeaders: false
  });

  app.use(webhookLimiter);

  app.get("/health", (_req, res) => {
    res.status(200).json({ ok: true, kafkaReady });
  });

  app.get("/webhook", (req, res) => {
    const result = verifyWebhookHandshake(req.query, config.facebookVerifyToken);
    if (!result.ok) {
      return res.status(403).send("Verification failed");
    }

    return res.status(200).send(result.challenge);
  });

  const { randomUUID } = require('crypto');

  app.post("/webhook", async (req, res) => {
    console.log(">>> Facebook gọi vào webhook");
    const signatureHeader = req.get("x-hub-signature-256");
    const isValid = verifyFacebookSignature(
      req.rawBody || Buffer.from(JSON.stringify(req.body || {})),
      signatureHeader,
      config.facebookAppSecret
    );

    if (!isValid) {
      return res.status(401).json({ error: "Invalid signature" });
    }

    if (!kafkaReady) {
      return res.status(503).json({
        accepted: false,
        error: "Kafka is not ready yet"
      });
    }

    let normalizedEvents = normalizeFacebookPayload(req.body);

    normalizedEvents = normalizedEvents.map((e) => ({
      ...e,
      event_id: e.event_id || randomUUID(),
      post_id: e.raw?.change?.value?.post_id || null,
      comment_id: e.raw?.change?.value?.comment_id || null,
      user_id: e.actor_id || e.raw?.change?.value?.from?.id || null
    }));

    try {
      await publisher.publish(normalizedEvents);
      return res.status(200).json({
        accepted: true,
        published_events: normalizedEvents.length
      });
    } catch (error) {
      return res.status(500).json({
        accepted: false,
        error: "Failed to publish to Kafka",
        details: error.message
      });
    }
  });

  connectPublisherWithRetry();

  const server = app.listen(config.port, () => {
    // eslint-disable-next-line no-console
    console.log(`webhook-service listening on port ${config.port}`);
  });

  async function shutdown(signal) {
    // eslint-disable-next-line no-console
    console.log(`Received ${signal}, shutting down...`);

    if (kafkaRetryTimer) {
      clearTimeout(kafkaRetryTimer);
      kafkaRetryTimer = null;
    }

    server.close(async () => {
      await publisher.disconnect();
      process.exit(0);
    });
  }

  process.on("SIGINT", () => {
    shutdown("SIGINT");
  });

  process.on("SIGTERM", () => {
    shutdown("SIGTERM");
  });
}

start().catch((error) => {
  // eslint-disable-next-line no-console
  console.error("Failed to start webhook-service", error);
  process.exit(1);
});
