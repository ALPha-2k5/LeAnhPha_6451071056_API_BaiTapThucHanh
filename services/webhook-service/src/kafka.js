const { Kafka, logLevel } = require("kafkajs");

function toKafkaLogLevel(level) {
  if (level === "debug") {
    return logLevel.DEBUG;
  }

  if (level === "warn") {
    return logLevel.WARN;
  }
  if (level === "error") {
    return logLevel.ERROR;
  }

  return logLevel.INFO;
}

function createKafkaPublisher({ brokers, clientId, topic, loggerLevel }) {
  const kafka = new Kafka({
    clientId,
    brokers,
    logLevel: toKafkaLogLevel(loggerLevel)
  });

  const producer = kafka.producer();

  async function connect() {
    await producer.connect();
  }

  async function publish(events) {
    if (!events || events.length === 0) {
      return;
    }

    await producer.send({
      topic,
      messages: events.map((event) => ({
        key: event.page_id || event.event_type,
        value: JSON.stringify(event)
      }))
    });
  }

  async function disconnect() {
    await producer.disconnect();
  }

  return {
    connect,
    publish,
    disconnect
  };
}

module.exports = {
  createKafkaPublisher
};
