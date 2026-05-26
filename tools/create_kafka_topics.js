const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'admin-client',
  brokers: ['localhost:9092']
});

const admin = kafka.admin();

const topics = [
  { topic: 'raw_events', numPartitions: 1, replicationFactor: 1 },
  { topic: 'reply_commands', numPartitions: 1, replicationFactor: 1 },
  { topic: 'send_failed', numPartitions: 1, replicationFactor: 1 },
  { topic: 'send_retry', numPartitions: 1, replicationFactor: 1 },
  { topic: 'dead_letter', numPartitions: 1, replicationFactor: 1 },
  { topic: 'processed_events', numPartitions: 1, replicationFactor: 1 },
  { topic: 'actions', numPartitions: 1, replicationFactor: 1 }
];

async function createTopics() {
  try {
    await admin.connect();
    console.log('Connected to Kafka...');

    console.log('\nCreating topics...');
    const existingTopics = await admin.listTopics();
    
    const topicsToCreate = topics.filter(t => !existingTopics.includes(t.topic));
    
    if (topicsToCreate.length > 0) {
      await admin.createTopics({
        topics: topicsToCreate,
        validateOnly: false,
        timeout: 30000
      });
      console.log(`✓ Created ${topicsToCreate.length} topic(s)`);
    } else {
      console.log('✓ All topics already exist');
    }

    console.log('\nExisting topics:');
    const allTopics = await admin.listTopics();
    allTopics.forEach(t => console.log(`  - ${t}`));

  } catch (err) {
    console.error('Error:', err.message);
    process.exit(1);
  } finally {
    await admin.disconnect();
  }
}

createTopics();
