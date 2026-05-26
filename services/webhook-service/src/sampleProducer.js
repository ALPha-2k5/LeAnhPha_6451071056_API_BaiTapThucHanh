const { Kafka } = require('kafkajs');
const { config } = require('./config');

async function run() {
  const kafka = new Kafka({ clientId: 'sample-producer', brokers: config.kafka.brokers });
  const producer = kafka.producer();
  await producer.connect();

  const sampleEvent = {
    schema_version: '1.0',
    source: 'facebook',
    event_type: 'comment',
    occurred_at: new Date().toISOString(),
    received_at: new Date().toISOString(),
    page_id: '12345',
    actor_id: 'user_678',
    conversation_id: 'post_1',
    object_id: 'comment_1',
    text: 'Check out this link: http://spam.example.com',
    raw: {}
  };

  await producer.send({
    topic: config.kafka.rawEventsTopic,
    messages: [{ key: sampleEvent.page_id, value: JSON.stringify(sampleEvent) }]
  });

  console.log('Sample event produced');
  await producer.disconnect();
}

run().catch((e) => {
  console.error(e);
  process.exit(1);
});
