const { Kafka } = require('kafkajs');
(async () => {
  const kafka = new Kafka({ brokers: ['localhost:9092'] });
  const producer = kafka.producer();
  await producer.connect();
  const msg = {
    command_id: 'test-cmd-1',
    event_id: 'evt-1',
    retry_count: 0,
    last_error: 'simulated failure',
    payload: { action: 'reply_comment', object_id: '123_456', reply_text: 'test' }
  };
  await producer.send({ topic: process.env.KAFKA_SEND_FAILED_TOPIC || 'send_failed', messages: [{ key: msg.command_id, value: JSON.stringify(msg) }] });
  console.log('sent');
  await producer.disconnect();
})();