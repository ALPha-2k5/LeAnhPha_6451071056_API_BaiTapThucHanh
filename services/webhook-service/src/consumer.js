const { Kafka, logLevel } = require("kafkajs");
const { config } = require("./config");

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
const { hideComment, replyToComment, banUser } = require('./facebookActions');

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
    /\b(chiết khấu|miễn phí|giảm giá|bán chạy)\b/i,           // discount patterns
    /\b(like|share|follow|inbox|click)\b/gi,                   // engagement bait
    /(hôm nay|bây giờ|ngay|lập tức).*(chỉ|từ|giá)/i,          // urgency patterns
    /\b(cần tiền|kiếm tiền|bán|mua|đầu tư)\b/i                // transaction spam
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

  const system = "You are a classifier. Respond with a single JSON object like {\"intent\": \"...\", \"sentiment\": \"positive|neutral|negative\"} only.";
  const prompt = `Classify the intent and sentiment for: ${JSON.stringify(text)}`;

  try {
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
        temperature: 0
      })
    });

    if (!res.ok) return { intent: null, sentiment: null };

    const payload = await res.json();
    const textReply = payload?.choices?.[0]?.message?.content || "";
    try {
      const parsed = JSON.parse(textReply);
      return { intent: parsed.intent || null, sentiment: parsed.sentiment || null };
    } catch (e) {
      const m = /intent\W*:\W*([a-zA-Z_ -]+)/i.exec(textReply);
      const s = /sentiment\W*:\W*(positive|neutral|negative)/i.exec(textReply);
      return { intent: m?.[1] || null, sentiment: s?.[1] || null };
    }
  } catch (e) {
    return { intent: null, sentiment: null };
  }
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
    return { action: 'hide_comment', reason: spamInfo.reason };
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

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      let event = null;
      try {
        event = JSON.parse(message.value.toString());
      } catch (e) {
        return;
      }

      const baseProcessed = {
        original: event,
        processed_at: new Date().toISOString(),
        status: 'processing'
      };

      try {
        const spamInfo = simpleSpamHeuristics(event.text);
        const ai = await classifyWithAI(event.text);
        ai.text = event.text;

        // const blacklisted = await state.isBlacklisted(event.actor_id); 
        const blacklisted = false; // Luôn giả vờ là chưa bị blacklist

        let record = { duplicateCount: 0, timesIn24h: 0 };
        // Bỏ qua comment từ chính Page
        if (event.actor_id === event.page_id) {
          console.log('[consumer] Skipping comment from page itself');
          return;
        }
        
        if (!blacklisted) {
          record = await state.recordActorMessage(event.actor_id, event.text);
        }

        const decision = blacklisted
          ? { action: 'noop', reason: 'blacklisted' }
          : decideAction({ spamInfo, duplicateCount: record.duplicateCount, timesIn24h: record.timesIn24h, ai: { ...ai, actor_id: event.actor_id } });

        if (decision.action === 'blacklist_user') {
          await state.addBlacklist(event.actor_id);
        }

        if (decision.action !== 'none' && decision.action !== 'noop') {
          const actionPayload = {
            action: decision.action,
            reason: decision.reason,
            page_id: event.page_id,
            actor_id: event.actor_id,
            object_id: event.object_id,
            event_type: event.event_type,
            event_occurred_at: event.occurred_at || new Date().toISOString(),
            created_at: new Date().toISOString()
          };

          console.log(`[consumer] action=${decision.action} page=${event.page_id} actor=${event.actor_id} object=${event.object_id}`);

          // attempt Facebook API side-effects when possible
          // Only hide when the event is a comment (Graph API hide applies to comments)
          if (decision.action === 'hide_comment' && config.facebookPageAccessToken) {
            if (event.event_type === 'comment') {
              try {
                const fbRes = await hideComment(config.facebookPageAccessToken, event.object_id);
                actionPayload.facebook_result = fbRes;
              } catch (e) {
                actionPayload.facebook_error = e.message || String(e);
              }
            } else {
              // Hiding is not applicable to non-comment events (e.g., messaging). Surface this.
              actionPayload.facebook_error = `hide_not_applicable_for_event_type:${event.event_type}`;
            }
          }

          if (decision.action === 'reply_comment' && config.facebookPageAccessToken) {
            try {
              const replyMessage = buildAutoReplyMessage({ text: event.text, ai });
              const fbRes = await replyToComment(config.facebookPageAccessToken, event.object_id, replyMessage);
              actionPayload.reply_message = replyMessage;
              actionPayload.facebook_result = fbRes;
            } catch (e) {
              actionPayload.facebook_error = e.message || String(e);
            }
          }

          if (decision.action === 'blacklist_user' && config.facebookPageAccessToken) {
            try {
              // Ẩn comment hiện tại thay vì ban user
              const fbRes = await hideComment(config.facebookPageAccessToken, event.object_id);
              actionPayload.facebook_result = fbRes;
            } catch (e) {
              actionPayload.facebook_error = e.message || String(e);
            }
          }

          if (decision.action === 'flag_review' && config.facebookPageAccessToken) {
            try {
              console.log(`[consumer] flagging comment ${event.object_id} for human review (reason: ${decision.reason})`);
              // Future: integrate with moderation queue API or send to dedicated Kafka topic
              actionPayload.flag_reason = decision.reason;
              actionPayload.flagged_for_review = true;
            } catch (e) {
              actionPayload.flag_error = e.message || String(e);
            }
          }

          await sendAction(config.kafka.actionsTopic, actionPayload);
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
      } catch (err) {
        const failed = { ...baseProcessed, status: 'failed', error: err.message || String(err) };
        await publishProcessed(config.kafka.processedEventsTopic, failed);
      }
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
  } catch (e) { }
  process.exit(0);
});
