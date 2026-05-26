const { normalizeFacebookPayload } = require('../src/normalize');

test('normalize comment event', () => {
  const payload = {
    object: 'page',
    entry: [
      {
        id: 'page_1',
        time: 1600000000,
        changes: [
          {
            field: 'feed',
            value: {
              item: 'comment',
              comment_id: 'c1',
              from: { id: 'user1' },
              message: 'Hello world',
              created_time: 1600000000
            }
          }
        ]
      }
    ]
  };

  const normalized = normalizeFacebookPayload(payload);
  expect(Array.isArray(normalized)).toBe(true);
  expect(normalized.length).toBe(1);
  const ev = normalized[0];
  expect(ev.event_type).toBe('comment');
  expect(ev.actor_id).toBe('user1');
  expect(ev.object_id).toBe('c1');
  expect(ev.text).toBe('Hello world');
});
