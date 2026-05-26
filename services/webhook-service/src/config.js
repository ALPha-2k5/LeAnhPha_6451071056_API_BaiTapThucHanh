const dotenv = require("dotenv");

dotenv.config();

function requiredEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
}

const config = {
  port: Number(process.env.PORT || 3001),
  logLevel: process.env.LOG_LEVEL || "info",
  facebookAppSecret: requiredEnv("FACEBOOK_APP_SECRET"),
  facebookVerifyToken: requiredEnv("FACEBOOK_VERIFY_TOKEN"),
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || "localhost:9092")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean),
    clientId: process.env.KAFKA_CLIENT_ID || "webhook-service",
    rawEventsTopic: process.env.KAFKA_RAW_EVENTS_TOPIC || "raw_events",
    processedEventsTopic: process.env.KAFKA_PROCESSED_EVENTS_TOPIC || "processed_events",
    actionsTopic: process.env.KAFKA_ACTIONS_TOPIC || "actions",
    consumerGroupId: process.env.KAFKA_CONSUMER_GROUP_ID || "core-consumer-group"
  }
};

// Optional Facebook page access token used by the consumer to perform actions
config.facebookPageAccessToken = process.env.FACEBOOK_PAGE_ACCESS_TOKEN || null;
config.facebookGraphVersion = process.env.FACEBOOK_GRAPH_VERSION || 'v17.0';

module.exports = { config };
