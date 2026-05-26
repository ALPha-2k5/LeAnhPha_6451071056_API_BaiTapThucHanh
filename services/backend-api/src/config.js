const dotenv = require("dotenv");

dotenv.config();

const config = {
  port: Number(process.env.PORT || 3000),
  logLevel: process.env.LOG_LEVEL || "info",
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || "localhost:9092")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean),
    clientId: process.env.KAFKA_CLIENT_ID || "backend-api",
    rawEventsTopic: process.env.KAFKA_RAW_EVENTS_TOPIC || "raw_events",
    processedEventsTopic: process.env.KAFKA_PROCESSED_EVENTS_TOPIC || "processed_events",
    actionsTopic: process.env.KAFKA_ACTIONS_TOPIC || "actions",
    replyCommandsTopic: process.env.KAFKA_REPLY_COMMANDS_TOPIC || "reply_commands",
    sendFailedTopic: process.env.KAFKA_SEND_FAILED_TOPIC || "send_failed",
    sendRetryTopic: process.env.KAFKA_SEND_RETRY_TOPIC || "send_retry",
    deadLetterTopic: process.env.KAFKA_DEAD_LETTER_TOPIC || "dead_letter",
    backendConsumerGroupId: process.env.KAFKA_BACKEND_CONSUMER_GROUP_ID || "backend-consumer-group"
  }
};

config.facebookPageAccessToken = process.env.FACEBOOK_PAGE_ACCESS_TOKEN || null;
config.facebookGraphVersion = process.env.FACEBOOK_GRAPH_VERSION || "v17.0";

module.exports = { config };