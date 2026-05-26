const { Kafka } = require('kafkajs');
(async () => {
  const kafka = new Kafka({ brokers: ['localhost:9092'] });
  const producer = kafka.producer();
  await producer.connect();
  const cmd = {
    command_id: 'cmd-invalid-token-1',
    event_id: 'evt-xyz',
    action: 'reply_comment',
    object_id: '123_456',
    reply_text: 'Auto reply test',
    page_id: 'page_1',
    actor_id: 'user_1'
  };
  await producer.send({ topic: process.env.KAFKA_REPLY_COMMANDS_TOPIC || 'reply_commands', messages: [{ key: cmd.command_id, value: JSON.stringify(cmd) }] });
  console.log('sent reply command with id', cmd.command_id);
  await producer.disconnect();
})();
