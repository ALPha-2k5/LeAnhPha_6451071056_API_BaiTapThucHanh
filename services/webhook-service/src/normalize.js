function toIsoTime(value) {
  if (!value) {
    return new Date().toISOString();
  }

  if (typeof value === "number") {
    if (value > 9999999999) {
      return new Date(value).toISOString();
    }
    return new Date(value * 1000).toISOString();
  }

  return new Date(value).toISOString();
}

function baseEvent({ eventType, occurredAt, pageId, raw }) {
  return {
    schema_version: "1.0",
    source: "facebook",
    event_type: eventType,
    occurred_at: toIsoTime(occurredAt),
    received_at: new Date().toISOString(),
    page_id: pageId || null,
    actor_id: null,
    conversation_id: null,
    object_id: null,
    text: null,
    raw
  };
}

function normalizeFeedChange(entry, change) {
  const value = change.value || {};

  const normalized = baseEvent({
    eventType: "comment",
    occurredAt: value.created_time || entry.time,
    pageId: entry.id,
    raw: { entry, change }
  });

  normalized.actor_id = value.from?.id || null;
  normalized.object_id = value.comment_id || value.post_id || null;
  normalized.conversation_id = value.post_id || null;
  normalized.text = value.message || null;

  return normalized;
}

function normalizeMessagingEvent(entry, messaging) {
  const message = messaging.message || {};

  const normalized = baseEvent({
    eventType: "message",
    occurredAt: messaging.timestamp || entry.time,
    pageId: entry.id,
    raw: { entry, messaging }
  });

  normalized.actor_id = messaging.sender?.id || null;
  normalized.object_id = message.mid || null;
  normalized.conversation_id = messaging.sender?.id || null;
  normalized.text = message.text || null;

  return normalized;
}

function normalizeFacebookPayload(payload) {
  const normalized = [];

  if (!payload || payload.object !== "page" || !Array.isArray(payload.entry)) {
    return normalized;
  }

  for (const entry of payload.entry) {
    if (Array.isArray(entry.changes)) {
      for (const change of entry.changes) {
        const isCommentEvent =
          change.field === "feed" &&
          (change.value?.item === "comment" || Boolean(change.value?.comment_id));

        if (isCommentEvent) {
          normalized.push(normalizeFeedChange(entry, change));
        }
      }
    }

    if (Array.isArray(entry.messaging)) {
      for (const messaging of entry.messaging) {
        if (messaging.message) {
          normalized.push(normalizeMessagingEvent(entry, messaging));
        }
      }
    }
  }

  return normalized;
}

module.exports = {
  normalizeFacebookPayload
};
