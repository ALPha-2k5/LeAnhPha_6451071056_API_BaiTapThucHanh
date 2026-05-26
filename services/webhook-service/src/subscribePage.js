require('dotenv').config();

function parseArgs(argv) {
  const args = {
    pageId: process.env.FACEBOOK_PAGE_ID,
    pageAccessToken: process.env.FACEBOOK_PAGE_ACCESS_TOKEN,
    graphVersion: process.env.FACEBOOK_GRAPH_VERSION || 'v19.0',
    subscribedFields: process.env.FACEBOOK_SUBSCRIBED_FIELDS || 'feed'
  };

  for (let index = 2; index < argv.length; index += 1) {
    const token = argv[index];
    const nextToken = argv[index + 1];

    if (token === '--page-id' && nextToken) {
      args.pageId = nextToken;
      index += 1;
    } else if (token === '--token' && nextToken) {
      args.pageAccessToken = nextToken;
      index += 1;
    } else if (token === '--graph-version' && nextToken) {
      args.graphVersion = nextToken;
      index += 1;
    } else if (token === '--fields' && nextToken) {
      args.subscribedFields = nextToken;
      index += 1;
    }
  }

  return args;
}

async function main() {
  const args = parseArgs(process.argv);

  if (!args.pageId) {
    throw new Error('Missing FACEBOOK_PAGE_ID. Set it in .env or pass --page-id.');
  }

  if (args.pageId === 'YOUR_PAGE_ID') {
    throw new Error('Replace YOUR_PAGE_ID with your real Facebook Page ID.');
  }

  if (!args.pageAccessToken) {
    throw new Error('Missing FACEBOOK_PAGE_ACCESS_TOKEN. Set it in .env or pass --token.');
  }

  if (args.pageAccessToken === 'YOUR_PAGE_ACCESS_TOKEN') {
    throw new Error('Replace YOUR_PAGE_ACCESS_TOKEN with a real Page Access Token.');
  }

  const url = `https://graph.facebook.com/${args.graphVersion}/${encodeURIComponent(args.pageId)}/subscribed_apps?subscribed_fields=${encodeURIComponent(args.subscribedFields)}&access_token=${encodeURIComponent(args.pageAccessToken)}`;

  // eslint-disable-next-line no-console
  console.log(`Subscribing page ${args.pageId} to fields: ${args.subscribedFields}`);

  const response = await fetch(url, {
    method: 'POST'
  });

  const responseText = await response.text();

  // eslint-disable-next-line no-console
  console.log(`Status: ${response.status}`);
  // eslint-disable-next-line no-console
  console.log(responseText);

  if (!response.ok) {
    throw new Error('Failed to subscribe page to app');
  }
}

main().catch((error) => {
  // eslint-disable-next-line no-console
  console.error('Page subscribe failed:', error.message);
  process.exit(1);
});
