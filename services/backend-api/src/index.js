const express = require('express');
const { Kafka } = require('kafkajs');
const { config } = require('./config');
const { hideComment, replyToComment, banUser } = require('./facebookActions');

async function start() {
  const app = express();

  app.get('/health', (_req, res) => res.json({ ok: true }));

  const kafka = new Kafka({ clientId: config.kafka.clientId + '-backend', brokers: config.kafka.brokers });
  const consumer = kafka.consumer({ groupId: (config.kafka.backendConsumerGroupId || 'backend-consumer-group') });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  // subscribe reply commands and send-retry topics
  await consumer.subscribe({ topic: config.kafka.actionsTopic, fromBeginning: false });
  await consumer.subscribe({ topic: config.kafka.replyCommandsTopic, fromBeginning: false });
  await consumer.subscribe({ topic: config.kafka.sendRetryTopic, fromBeginning: false });

  const Redis = require('ioredis');
  const client = require('prom-client');
  const fbActions = require('./facebookActions');

  const redis = new Redis(process.env.REDIS_URL || undefined);

  // metrics
  const collectDefaultMetrics = client.collectDefaultMetrics;
  collectDefaultMetrics();
  const sendFailedCounter = new client.Counter({ name: 'backend_send_failed_total', help: 'Total send_failed published' });
  const deadLetterCounter = new client.Counter({ name: 'backend_dead_letter_total', help: 'Total dead letters published by backend' });
  const metricsPort = Number(process.env.METRICS_PORT || (config.port + 1000));
  const http = require('http');
  http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
      res.setHeader('Content-Type', client.register.contentType);
      res.end(await client.register.metrics());
    } else {
      res.statusCode = 404;
      res.end('not found');
    }
  }).listen(metricsPort);

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      let payload = null;
      try {
        payload = JSON.parse(message.value.toString());
        console.log('[backend-api] received', topic, payload);
        if (!config.facebookPageAccessToken) {
          console.warn('[backend-api] no PAGE access token configured, skipping Facebook API call');
          return;
        }

        // Circuit open? skip calls and publish send_failed for retry
        if (fbActions.isCircuitOpen && fbActions.isCircuitOpen()) {
          console.warn(`[backend-api] [BACKEND][CIRCUIT_BREAKER] open: facebook_api_unavailable, command_id=${payload.command_id}`);
          throw new Error('facebook_circuit_open');
        }

        // idempotency: use Redis SETNX
        if (payload.command_id) {
          const idKey = `idempotency:${payload.command_id}`;
          const locked = await redis.set(idKey, '1', 'NX', 'EX', 60 * 60 * 24); // 24h
          if (!locked) {
            console.log(`[backend-api] [BACKEND][IDEMPOTENCY] skip: command_id=${payload.command_id} (already processed)`);
            return;
          }
          console.log(`[backend-api] [BACKEND][IDEMPOTENCY] locked: command_id=${payload.command_id}`);
        }

        // unify handling for fresh commands and retries
        console.log(`[backend-api] [BACKEND][ACTION] executing: command_id=${payload.command_id} action=${payload.action} target=${payload.object_id}`);
        if (payload.action === 'hide_comment') {
          // Only attempt to hide if this is a comment event
          if (payload.event_type && payload.event_type !== 'comment') {
            console.warn(`[backend-api] [BACKEND][ACTION] hide_comment_skipped_not_comment: command_id=${payload.command_id} event_type=${payload.event_type}`);
          } else {
            await fbActions.hideComment(config.facebookPageAccessToken, payload.object_id);
            console.log(`[backend-api] [BACKEND][ACTION] hide_comment_success: command_id=${payload.command_id}`);
          }
        } else if (payload.action === 'reply_comment') {
          await fbActions.replyToComment(config.facebookPageAccessToken, payload.object_id, payload.reply_text || '');
          console.log(`[backend-api] [BACKEND][ACTION] reply_comment_success: command_id=${payload.command_id}`);
        } else if (payload.action === 'blacklist_user') {
          await fbActions.banUser(config.facebookPageAccessToken, payload.page_id, payload.actor_id);
          console.log(`[backend-api] [BACKEND][ACTION] ban_user_success: command_id=${payload.command_id}`);
        } else if (payload.action === 'flag_review') {
          console.log(`[backend-api] [BACKEND][ACTION] flagged_for_review: command_id=${payload.command_id}`);
        }
      } catch (e) {
          console.error(`[backend-api] [BACKEND][ERROR] action_error: command_id=${payload?.command_id} error=${e.message || e}`);
          try {
            // Decide if error is retryable. If non-retryable (e.g., OAuthException / invalid token), send to dead_letter immediately.
            const fbErr = e.response && e.response.error ? e.response.error : null;
            const nonRetry = fbErr && (fbErr.type === 'OAuthException' || fbErr.code === 190 || fbErr.error_subcode === 33);

            if (nonRetry) {
              console.error(`[backend-api] [BACKEND][DLQ] non_retryable_error: command_id=${payload?.command_id} error_type=${fbErr?.type} code=${fbErr?.code} -> moving_to_dead_letter`);
              const dlq = {
                command_id: payload?.command_id || null,
                event_id: payload?.event_id || null,
                last_error: e.message || String(e),
                payload: payload || null,
                moved_at: new Date().toISOString()
              };
              await producer.send({ topic: config.kafka.deadLetterTopic, messages: [{ key: dlq.command_id || 'dlq', value: JSON.stringify(dlq) }] });
              deadLetterCounter.inc();
            } else {
              // publish to send_failed topic for retry orchestration
              console.warn(`[backend-api] [BACKEND][RETRY] retryable_error: command_id=${payload?.command_id} error=${e.message} -> publishing_to_send_failed`);
              const failed = {
                command_id: payload?.command_id || null,
                event_id: payload?.event_id || null,
                retry_count: 0,
                last_error: e.message || String(e),
                payload: payload || null
              };
              await producer.send({ topic: config.kafka.sendFailedTopic, messages: [{ key: failed.command_id || 'failed', value: JSON.stringify(failed) }] });
              sendFailedCounter.inc();
            }
          } catch (err2) {
            console.error('[backend-api] failed to publish failure topic', err2.message || err2);
          }
        }
      }
  });

  const port = config.port;
  app.listen(port, () => console.log(`backend-api listening on ${port}`));
}

start().catch(err => { console.error('backend-api start failed', err); process.exit(1); });