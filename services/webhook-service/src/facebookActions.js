const fetch = global.fetch;
const { config } = require('./config');

if (!fetch) {
  throw new Error('Global fetch is required (Node.js >= 18)');
}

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
    const err = new Error('Facebook ban user failed');
    err.response = json;
    throw err;
  }
  return json;
}

module.exports = {
  hideComment,
  replyToComment,
  banUser
};
