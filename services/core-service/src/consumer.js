const { Kafka, logLevel } = require("kafkajs");
const { config } = require('./config');
const client = require('prom-client');
const http = require('http');

function toKafkaLogLevel(level) {
  if (level === "debug") return logLevel.DEBUG;
  if (level === "warn") return logLevel.WARN;
  if (level === "error") return logLevel.ERROR;
  return logLevel.INFO;
}

const kafka = new Kafka({
  clientId: config.kafka.clientId + "-consumer",
  brokers: config.kafka.brokers,
  logLevel: toKafkaLogLevel(config.logLevel)
});

const consumer = kafka.consumer({ groupId: config.kafka.consumerGroupId });
const producer = kafka.producer();

const state = require('./state');
const { randomUUID } = require('crypto');

function containsLink(text) {
  if (!text) return false;
  const urlRe = /https?:\/\//i;
  return urlRe.test(text);
}

function simpleSpamHeuristics(text) {
  if (!text) return { isSpam: false, reason: null, level: 'none' };
  const lower = text.toLowerCase();
  
  // Promo pattern
  if (lower.includes('free') && lower.includes('click')) {
    return { isSpam: true, reason: 'promo_click', level: 'high' };
  }
  
  // Vietnamese spam keywords
  const vietnameseSpamPatterns = [
    /\b(chiết khấu|miễn phí|giảm giá|bán chạy)\b/i,
    /\b(like|share|follow|inbox|click)\b/gi,
    /(hôm nay|bây giờ|ngay|lập tức).*(chỉ|từ|giá)/i,
    /\b(cần tiền|kiếm tiền|bán|mua|đầu tư)\b/i
  ];
  
  for (const pattern of vietnameseSpamPatterns) {
    if (pattern.test(text)) {
      return { isSpam: true, reason: 'vietnamese_spam_keyword', level: 'medium' };
    }
  }
  
  if (containsLink(text)) {
    return { isSpam: true, reason: 'contains_link', level: 'medium' };
  }
  
  const repeatedChar = /(.)\1{6,}/.test(text);
  if (repeatedChar) return { isSpam: true, reason: 'repeated_chars', level: 'medium' };
  
  return { isSpam: false, reason: null, level: 'none' };
}

async function classifyWithAI(text) {
  const key = process.env.OPENAI_API_KEY;
  if (!key || !text) return { intent: null, sentiment: null };
  // Simple retry + circuit breaker
  const system = "You are a classifier. Respond with a single JSON object like {\"intent\": \"...\", \"sentiment\": \"positive|neutral|negative\"} only.";
  const prompt = `Classify the intent and sentiment for: ${JSON.stringify(text)}`;

  // Circuit breaker state (module-scoped)
  if (!classifyWithAI._cb) classifyWithAI._cb = { failures: 0, lastFailure: 0 };
  const CB_MAX_FAIL = Number(process.env.AI_CB_MAX_FAIL || 5);
  const CB_COOLDOWN_MS = Number(process.env.AI_CB_COOLDOWN_MS || 60 * 1000);
  const now = Date.now();
  if (classifyWithAI._cb.failures >= CB_MAX_FAIL && (now - classifyWithAI._cb.lastFailure) < CB_COOLDOWN_MS) {
    // circuit open: skip AI
    return { intent: null, sentiment: null };
  }

  const maxAttempts = Number(process.env.AI_RETRY_MAX || 3);
  let attempt = 0;
  let lastErr = null;
  while (attempt < maxAttempts) {
    attempt += 1;
    try {
      const start = Date.now();
      const res = await fetch("https://api.openai.com/v1/chat/completions", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${key}`,
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          model: process.env.OPENAI_MODEL || "gpt-4o-mini",
          messages: [
            { role: "system", content: system },
            { role: "user", content: prompt }
          ],
          temperature: 0,
          response_format: { type: "json_object" }
        })
      });

      const duration = (Date.now() - start) / 1000;
      if (classifyWithAI._metrics && classifyWithAI._metrics.aiLatency) classifyWithAI._metrics.aiLatency.observe(duration);

      if (!res.ok) {
        const errorText = await res.text();
        lastErr = new Error(`AI HTTP ${res.status}: ${errorText || "empty response"}`);
        throw lastErr;
      }

      const payload = await res.json();
      const textReply = payload?.choices?.[0]?.message?.content || "";
      // reset circuit breaker on success
      classifyWithAI._cb.failures = 0;

      try {
        const parsed = JSON.parse(textReply);
        return { intent: parsed.intent || null, sentiment: parsed.sentiment || null };
      } catch (e) {
        const m = /intent\W*:\W*([a-zA-Z_ -]+)/i.exec(textReply);
        const s = /sentiment\W*:\W*(positive|neutral|negative)/i.exec(textReply);
        return { intent: m?.[1] || null, sentiment: s?.[1] || null };
      }
    } catch (e) {
      lastErr = e;
      classifyWithAI._cb.failures += 1;
      classifyWithAI._cb.lastFailure = Date.now();
      console.error(`[core-consumer] [CORE][AI][ERROR] attempt=${attempt}/${maxAttempts} error=${e.message || String(e)}`);
      const backoff = Math.pow(2, attempt) * 200;
      await new Promise((r) => setTimeout(r, backoff));
    }
  }

  if (lastErr) {
    console.error(`[core-consumer] [CORE][AI][FAIL] giving up after ${maxAttempts} attempts: ${lastErr.message || String(lastErr)}`);
  }

  // after attempts, keep circuit breaker state
  return { intent: null, sentiment: null };
}

function shouldAutoReply({ text, ai }) {
  if (!text) return false;

  const normalized = text.toLowerCase();
  const looksLikeQuestion = normalized.includes('?') || /\b(bao nhiêu|giá|khi nào|ở đâu|thế nào|có không|là gì)\b/i.test(normalized);
  const complaint = ai?.intent === 'complaint' || ai?.sentiment === 'negative';
  const infoRequest = ai?.intent === 'ask_price' || ai?.intent === 'question' || ai?.intent === 'support';

  return looksLikeQuestion || complaint || infoRequest;
}

function buildAutoReplyMessage({ text, ai }) {
  if (ai?.intent === 'ask_price' || /\bgiá\b/i.test(text || '')) {
    return 'Cảm ơn bạn đã quan tâm. Bạn vui lòng inbox page hoặc để lại số điện thoại để bên mình gửi báo giá chi tiết nhé.';
  }

  if (ai?.intent === 'complaint' || ai?.sentiment === 'negative') {
    return 'Mình xin lỗi vì trải nghiệm chưa tốt. Bạn vui lòng inbox page hoặc để lại thông tin để bên mình hỗ trợ ngay nhé.';
  }

  return 'Cảm ơn bạn đã bình luận. Mình sẽ kiểm tra và phản hồi bạn sớm nhất có thể.';
}

function decideAction({ spamInfo, duplicateCount, timesIn24h, ai }) {
  // High priority: immediate hide
  if (spamInfo.isSpam && spamInfo.level === 'high') {
    return { action: 'hide_comment', reason: spamInfo.reason };
  }

  // Repeat offender or duplicate pattern
  if (timesIn24h >= 3) {
    return { action: 'blacklist_user', reason: 'repeat_spam_24h' };
  }
  
  if (duplicateCount >= 2) {
    return { action: 'flag_review', reason: 'duplicate_message_pattern' };
  }

  // Medium priority: flag for human review
  if (spamInfo.isSpam && spamInfo.level === 'medium') {
    return { action: 'flag_review', reason: spamInfo.reason };
  }

  // Auto-reply for questions/complaints
  if (shouldAutoReply({ text: ai?.text, ai })) {
    return { action: 'reply_comment', reason: 'auto_reply_rule' };
  }

  if (ai?.sentiment === 'negative' && ai?.intent === 'complaint') {
    return { action: 'notify_support', reason: 'user_complaint' };
  }

  return { action: 'none', reason: null };
}

async function sendAction(actionTopic, actionPayload) {
  await producer.send({
    topic: actionTopic,
    messages: [{ key: actionPayload.actor_id || actionPayload.page_id || 'action', value: JSON.stringify(actionPayload) }]
  });
}

async function publishProcessed(processedTopic, payload) {
  await producer.send({ topic: processedTopic, messages: [{ key: payload.page_id || payload.event_type, value: JSON.stringify(payload) }] });
}

async function run() {
  await state.connect();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: config.kafka.rawEventsTopic, fromBeginning: false });

  // Metrics setup
  const collectDefaultMetrics = client.collectDefaultMetrics;
  collectDefaultMetrics();
  const processedCounter = new client.Counter({ name: 'core_processed_total', help: 'Total processed events' });
  const failedCounter = new client.Counter({ name: 'core_processed_failed_total', help: 'Total failed events' });
  const aiLatency = new client.Histogram({ name: 'core_ai_latency_seconds', help: 'AI call latency seconds', buckets: [0.1, 0.5, 1, 2, 5, 10] });
  const processingTime = new client.Histogram({ name: 'core_processing_seconds', help: 'Processing time seconds', buckets: [0.01, 0.1, 0.5, 1, 2, 5] });
  classifyWithAI._metrics = { aiLatency };

  const metricsPort = Number(process.env.METRICS_PORT || (config.port + 1000));
  http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
      res.setHeader('Content-Type', client.register.contentType);
      res.end(await client.register.metrics());
    } else {
      res.statusCode = 404;
      res.end('not found');
    }
  }).listen(metricsPort);

  // Consumer with batch processing and manual commits
  const CONCURRENCY = Number(process.env.CORE_CONCURRENCY || 4);
  const PAUSE_THRESHOLD = Number(process.env.CORE_PAUSE_QUEUE || 1000);

  await consumer.run({
    autoCommit: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
      const startBatch = Date.now();
      const messages = batch.messages.slice();

      // simple worker pool
      const workers = new Array(CONCURRENCY).fill(null).map(async () => {
        while (messages.length > 0 && isRunning()) {
          const msg = messages.shift();
          if (!msg) break;
          let event = null;
          try {
            event = JSON.parse(msg.value.toString());
          } catch (e) {
            // skip invalid
            resolveOffset(msg.offset);
            continue;
          }

          const timer = processingTime.startTimer();
          const baseProcessed = {
            original: event,
            processed_at: new Date().toISOString(),
            status: 'processing'
          };

          try {
            const spamInfo = simpleSpamHeuristics(event.text);
            console.log(`[core-consumer] [CORE][SPAM] event_id=${event.event_id} is_spam=${spamInfo.isSpam} level=${spamInfo.level} reason=${spamInfo.reason}`);
            
            console.log(`[core-consumer] [CORE][AI] calling: event_id=${event.event_id} text_length=${(event.text || '').length}`);
            const ai = await classifyWithAI(event.text);
            console.log(`[core-consumer] [CORE][AI] result: event_id=${event.event_id} intent=${ai.intent} sentiment=${ai.sentiment}`);
            ai.text = event.text;

            const blacklisted = await state.isBlacklisted(event.actor_id);

            let record = { duplicateCount: 0, timesIn24h: 0, timesInWindow: 0 };
            if (!blacklisted) {
              record = await state.recordActorMessage(event.actor_id, event.text);
            }

            // Rate limiting: if actor posts too frequently, mark pending_review and skip AI/automation
            const RATE_LIMIT_COUNT = Number(process.env.CORE_RATE_LIMIT_COUNT || 20);
            const RATE_LIMIT_WINDOW_MS = Number(process.env.CORE_RATE_LIMIT_WINDOW_MS || 60 * 1000);
            if (record.timesInWindow >= RATE_LIMIT_COUNT) {
              console.log(`[CORE][RATE_LIMIT] actor_id=${event.actor_id} messages_in_window=${record.timesInWindow} threshold=${RATE_LIMIT_COUNT}`);
              const pending = {
                original: event,
                processed_at: new Date().toISOString(),
                status: 'pending_review',
                action_status: 'rate_limited',
                analysis: {
                  reason: 'rate_limit_exceeded',
                  timesInWindow: record.timesInWindow,
                  windowMs: RATE_LIMIT_WINDOW_MS
                }
              };
              await publishProcessed(config.kafka.processedEventsTopic, pending);
              processedCounter.inc();
              // do not call AI or send commands for this message
              resolveOffset(msg.offset);
              await heartbeat();
              continue;
            }

            const decision = blacklisted
              ? { action: 'noop', reason: 'blacklisted' }
              : decideAction({ spamInfo, duplicateCount: record.duplicateCount, timesIn24h: record.timesIn24h, ai: { ...ai, actor_id: event.actor_id } });
            
            console.log(`[core-consumer] [CORE][DECISION] event_id=${event.event_id} action=${decision.action} reason=${decision.reason} duplicate_count=${record.duplicateCount} times_24h=${record.timesIn24h} blacklisted=${blacklisted}`);

            if (decision.action === 'blacklist_user') {
              console.log(`[core-consumer] [CORE][BLACKLIST] actor_id=${event.actor_id}`);
              await state.addBlacklist(event.actor_id);
            }

            if (decision.action !== 'none' && decision.action !== 'noop') {
              const commandPayload = {
                command_id: randomUUID(),
                event_id: event.event_id || null,
                action: decision.action,
                target: event.object_id,
                reply_text: decision.action === 'reply_comment' ? buildAutoReplyMessage({ text: event.text, ai }) : null,
                intent: ai?.intent || null,
                sentiment: ai?.sentiment || null,
                page_id: event.page_id,
                actor_id: event.actor_id,
                object_id: event.object_id,
                created_at: new Date().toISOString()
              };

              await sendAction(config.kafka.replyCommandsTopic, commandPayload);
            }

            const processed = {
              ...baseProcessed,
              status: 'processed',
              action_status: decision.action,
              analysis: {
                spam: spamInfo,
                ai,
                decision
              }
            };

            await publishProcessed(config.kafka.processedEventsTopic, processed);
            processedCounter.inc();
          } catch (err) {
            const failed = { ...baseProcessed, status: 'failed', error: err.message || String(err) };
            await publishProcessed(config.kafka.processedEventsTopic, failed);
            failedCounter.inc();
          } finally {
            timer();
            resolveOffset(msg.offset);
            await heartbeat();
          }
        }
      });

      // pause/resume based on batch size
      if (batch.messages.length > PAUSE_THRESHOLD) {
        consumer.pause([{ topic: batch.topic }]);
        setTimeout(() => consumer.resume([{ topic: batch.topic }]), 1000);
      }

      await Promise.all(workers);

      // commit offset after batch processed
      const lastOffset = batch.highWatermark; // highWatermark is next offset
      await consumer.commitOffsets([{ topic: batch.topic, partition: batch.partition, offset: lastOffset }]);

      const batchDuration = (Date.now() - startBatch) / 1000;
      // small log
      console.log(`[core-consumer] processed batch topic=${batch.topic} partition=${batch.partition} messages=${batch.messages.length} time=${batchDuration}s`);
    }
  });
}

run().catch((err) => {
  // eslint-disable-next-line no-console
  console.error('Consumer initialization failed, retrying in 5s:', err.message);
  setTimeout(() => {
    run().catch((retryErr) => {
      // eslint-disable-next-line no-console
      console.error('Consumer retry failed, giving up:', retryErr.message);
      process.exit(1);
    });
  }, 5000);
});

process.on('SIGINT', async () => {
  console.log('Shutting down consumer...');
  try {
    await consumer.disconnect();
    await producer.disconnect();
    await state.disconnect();
  } catch (e) {}
  process.exit(0);
});