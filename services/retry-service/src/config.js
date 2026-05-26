const dotenv = require("dotenv");

dotenv.config();

const config = {
  port: Number(process.env.PORT || 3003),
  logLevel: process.env.LOG_LEVEL || "info",
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || "localhost:9092")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean),
    clientId: process.env.KAFKA_CLIENT_ID || "retry-service",
    sendFailedTopic: process.env.KAFKA_SEND_FAILED_TOPIC || "send_failed",
    sendRetryTopic: process.env.KAFKA_SEND_RETRY_TOPIC || "send_retry",
    deadLetterTopic: process.env.KAFKA_DEAD_LETTER_TOPIC || "dead_letter",
    consumerGroupId: process.env.RETRY_CONSUMER_GROUP_ID || process.env.KAFKA_CONSUMER_GROUP_ID || "retry-consumer-group"
  }
};

module.exports = { config };