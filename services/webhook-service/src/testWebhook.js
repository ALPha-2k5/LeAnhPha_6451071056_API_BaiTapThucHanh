require('dotenv').config();

const crypto = require('crypto');

function parseArgs(argv) {
  const args = {
    url: process.env.WEBHOOK_TEST_URL || 'http://localhost:3001/webhook',
    secret: process.env.FACEBOOK_APP_SECRET,
    pageId: process.env.WEBHOOK_TEST_PAGE_ID || '1234567890',
    actorId: process.env.WEBHOOK_TEST_ACTOR_ID || 'user_123',
    commentId: process.env.WEBHOOK_TEST_COMMENT_ID || 'comment_123',
    postId: process.env.WEBHOOK_TEST_POST_ID || 'post_123',
    message: process.env.WEBHOOK_TEST_MESSAGE || 'Shop giá bao nhiêu?',
    createdTime: process.env.WEBHOOK_TEST_CREATED_TIME || Math.floor(Date.now() / 1000).toString()
  };

  for (let index = 2; index < argv.length; index += 1) {
    const token = argv[index];
    const nextToken = argv[index + 1];

    if (token === '--url' && nextToken) {
      args.url = nextToken;
      index += 1;
    } else if (token === '--secret' && nextToken) {
      args.secret = nextToken;
      index += 1;
    } else if (token === '--page-id' && nextToken) {
      args.pageId = nextToken;
      index += 1;
    } else if (token === '--actor-id' && nextToken) {
      args.actorId = nextToken;
      index += 1;
    } else if (token === '--comment-id' && nextToken) {
      args.commentId = nextToken;
      index += 1;
    } else if (token === '--post-id' && nextToken) {
      args.postId = nextToken;
      index += 1;
    } else if (token === '--message' && nextToken) {
      args.message = nextToken;
      index += 1;
    } else if (token === '--created-time' && nextToken) {
      args.createdTime = nextToken;
      index += 1;
    }
  }

  return args;
}

function buildPayload(args) {
  return {
    object: 'page',
    entry: [
      {
        id: args.pageId,
        time: Number(args.createdTime),
        changes: [
          {
            field: 'feed',
            value: {
              item: 'comment',
              comment_id: args.commentId,
              post_id: args.postId,
              from: { id: args.actorId },
              message: args.message,
              created_time: Number(args.createdTime)
            }
          }
        ]
      }
    ]
  };
}

function signPayload(payload, secret) {
  const body = JSON.stringify(payload);
  const signature = crypto.createHmac('sha256', secret).update(body).digest('hex');
  return {
    body,
    signature: `sha256=${signature}`
  };
}

async function main() {
  const args = parseArgs(process.argv);

  if (!args.secret) {
    throw new Error('Missing FACEBOOK_APP_SECRET. Set it in .env or pass --secret.');
  }

  const payload = buildPayload(args);
  const { body, signature } = signPayload(payload, args.secret);

  // eslint-disable-next-line no-console
  console.log('Sending webhook test payload...');
  // eslint-disable-next-line no-console
  console.log(`URL: ${args.url}`);
  // eslint-disable-next-line no-console
  console.log(`Signature: ${signature}`);

  const response = await fetch(args.url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-hub-signature-256': signature
    },
    body
  });

  const responseText = await response.text();
  // eslint-disable-next-line no-console
  console.log(`Status: ${response.status}`);
  // eslint-disable-next-line no-console
  console.log(responseText);
}

main().catch((error) => {
  // eslint-disable-next-line no-console
  console.error('Webhook test failed:', error.message);
  process.exit(1);
});
