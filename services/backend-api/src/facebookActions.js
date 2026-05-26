const fetch = global.fetch;
const { config } = require('./config');

if (!fetch) {
  throw new Error('Global fetch is required (Node.js >= 18)');
}

// circuit breaker state for Facebook API
if (!global._fb_cb) global._fb_cb = { failures: 0, lastFailure: 0 };
const FB_CB_MAX_FAIL = Number(process.env.FB_CB_MAX_FAIL || 10);
const FB_CB_COOLDOWN_MS = Number(process.env.FB_CB_COOLDOWN_MS || 30 * 1000);

function graphBase() {
  const ver = config.facebookGraphVersion || 'v17.0';
  return `https://graph.facebook.com/${ver}`;
}

async function hideComment(pageAccessToken, commentId) {
  if (!pageAccessToken) throw new Error('Missing page access token');
  if (!commentId) throw new Error('Missing comment id');

  const url = `${graphBase()}/${encodeURIComponent(commentId)}`;

  const body = new URLSearchParams();
  body.append('is_hidden', 'true');
  body.append('access_token', pageAccessToken);

  const res = await fetch(url, { method: 'POST', body });
  const json = await res.json();
  if (!res.ok) {
    if (json?.error?.error_subcode === 1446036) {
      return { already_hidden: true }; // coi như thành công
    }
    // increment circuit breaker failures
    global._fb_cb.failures += 1;
    global._fb_cb.lastFailure = Date.now();
    const err = new Error('Facebook hide comment failed');
    err.response = json;
    throw err;
  }
  return json;
}

async function replyToComment(pageAccessToken, commentId, message) {
  if (!pageAccessToken) throw new Error('Missing page access token');
  if (!commentId) throw new Error('Missing comment id');
  if (!message) throw new Error('Missing reply message');

  const url = `${graphBase()}/${encodeURIComponent(commentId)}/comments`;

  const body = new URLSearchParams();
  body.append('message', message);
  body.append('access_token', pageAccessToken);

  const res = await fetch(url, { method: 'POST', body });
  const json = await res.json();
  if (!res.ok) {
    global._fb_cb.failures += 1;
    global._fb_cb.lastFailure = Date.now();
    const err = new Error('Facebook reply comment failed');
    err.response = json;
    throw err;
  }

  return json;
}

async function banUser(pageAccessToken, pageId, userId) {
  if (!pageAccessToken) throw new Error('Missing page access token');
  if (!pageId) throw new Error('Missing page id');
  if (!userId) throw new Error('Missing user id');

  const url = `${graphBase()}/${encodeURIComponent(pageId)}/banned`;

  const body = new URLSearchParams();
  // Graph API may expect `uid` or `user`; include both for compatibility
  body.append('uid', userId);
  body.append('user', userId);
  body.append('access_token', pageAccessToken);

  const res = await fetch(url, { method: 'POST', body });
  const json = await res.json();
  if (!res.ok) {
    global._fb_cb.failures += 1;
    global._fb_cb.lastFailure = Date.now();
    const err = new Error('Facebook ban user failed');
    err.response = json;
    throw err;
  }
  return json;
}

function isCircuitOpen() {
  const cb = global._fb_cb;
  if (!cb) return false;
  if (cb.failures >= FB_CB_MAX_FAIL) {
    if ((Date.now() - cb.lastFailure) < FB_CB_COOLDOWN_MS) return true;
    // cooldown passed, reset
    cb.failures = 0;
    return false;
  }
  return false;
}

module.exports = {
  hideComment,
  replyToComment,
  banUser,
  isCircuitOpen
};
