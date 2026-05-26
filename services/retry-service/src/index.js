const express = require('express');
const { Kafka } = require('kafkajs');
const { config } = require('./config');

const MAX_RETRIES = Number(process.env.RETRY_MAX || 3);
const BASE_BACKOFF_MS = Number(process.env.RETRY_BASE_MS || 1000); // 1s default base
const client = require('prom-client');

async function start() {
  const app = express();

  app.get('/health', (_req, res) => res.json({ ok: true }));

  const kafka = new Kafka({ clientId: (config.kafka.clientId || 'retry-service') + '-retry', brokers: config.kafka.brokers });
  const consumer = kafka.consumer({ groupId: config.kafka.consumerGroupId });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  // metrics
  const collectDefaultMetrics = client.collectDefaultMetrics;
  collectDefaultMetrics();
  const deadLetterCounter = new client.Counter({ name: 'retry_dead_letter_total', help: 'Total messages moved to dead letter' });
  const metricsPort = Number(process.env.METRICS_PORT || (Number(process.env.PORT || 3003) + 1000));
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

  await consumer.subscribe({ topic: config.kafka.sendFailedTopic, fromBeginning: false });

  async function scheduleRetry(failed) {
    const retryCount = Number(failed.retry_count || 0);
    if (retryCount >= MAX_RETRIES) {
      // publish to dead letter
      console.error(`[retry-service] [RETRY][DLQ] max_retries_reached: command_id=${failed.command_id} retry_count=${retryCount} -> moving_to_dead_letter`);
      const dlq = {
        ...failed,
        dead_at: new Date().toISOString()
      };
      await producer.send({ topic: config.kafka.deadLetterTopic, messages: [{ key: failed.command_id || 'dlq', value: JSON.stringify(dlq) }] });
      deadLetterCounter.inc();
      return;
    }

    const nextCount = retryCount + 1;
    const delay = BASE_BACKOFF_MS * Math.pow(2, retryCount);
    const retryMsg = {
      ...failed,
      retry_count: nextCount,
      scheduled_at: new Date(Date.now() + delay).toISOString()
    };

    console.log(`[retry-service] [RETRY][BACKOFF] scheduling: command_id=${failed.command_id} attempt=${nextCount}/${MAX_RETRIES} delay=${delay}ms backoff_formula=${BASE_BACKOFF_MS}*2^${retryCount}`);

    setTimeout(async () => {
      try {
        console.log(`[retry-service] [RETRY][SEND] send_retry: command_id=${retryMsg.command_id} attempt=${nextCount}`);
        await producer.send({ topic: config.kafka.sendRetryTopic, messages: [{ key: retryMsg.command_id || 'retry', value: JSON.stringify(retryMsg) }] });
      } catch (e) {
        console.error(`[retry-service] [RETRY][DLQ] failed_to_publish_send_retry: command_id=${retryMsg.command_id} error=${e.message} -> moving_to_dead_letter`);
        // If publish fails, push to dead_letter to avoid infinite loop
        const dlq = { ...retryMsg, dead_at: new Date().toISOString(), last_error: e.message || String(e) };
        await producer.send({ topic: config.kafka.deadLetterTopic, messages: [{ key: dlq.command_id || 'dlq', value: JSON.stringify(dlq) }] });
      }
    }, delay);
  }

  await consumer.run({
    eachMessage: async ({ message }) => {
      let failed = null;
      try {
        failed = JSON.parse(message.value.toString());
      } catch (e) {
        console.error('[retry-service] invalid message, skipping', e.message || e);
        return;
      }

      try {
        await scheduleRetry(failed);
      } catch (e) {
        console.error('[retry-service] scheduleRetry error', e.message || e);
      }
    }
  });

  const port = config.port;
  app.listen(port, () => console.log(`retry-service listening on ${port}`));
}

start().catch(err => { console.error('retry-service start failed', err); process.exit(1); });