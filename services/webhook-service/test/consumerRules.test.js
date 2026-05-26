const { normalizeFacebookPayload } = require('../src/normalize');

test('normalizes a page comment event without Kafka', () => {
  const payload = {
    object: 'page',
    entry: [
      {
        id: 'page_123',
        time: 1710000000,
        changes: [
          {
            field: 'feed',
            value: {
              item: 'comment',
              comment_id: 'comment_123',
              post_id: 'post_123',
              from: { id: 'user_123' },
              message: 'Shop giá bao nhiêu?',
              created_time: 1710000000
            }
          }
        ]
      }
    ]
  };

  const events = normalizeFacebookPayload(payload);
  expect(events).toHaveLength(1);
  expect(events[0]).toMatchObject({
    event_type: 'comment',
    page_id: 'page_123',
    actor_id: 'user_123',
    object_id: 'comment_123',
    text: 'Shop giá bao nhiêu?'
  });
});
