const Redis = require('ioredis');
const crypto = require('crypto');

let redisClient = null;

function makeClient() {
  if (redisClient) return redisClient;
  const url = process.env.REDIS_URL || null;
  const options = url ? { url } : undefined;
  redisClient = new Redis(options);
  return redisClient;
}

function msgHash(text) {
  return crypto.createHash('sha1').update(text || '').digest('hex').slice(0, 32);
}

async function connect() {
  const r = makeClient();
  try {
    await r.ping();
  } catch (e) {
    throw e;
  }
}

async function disconnect() {
  if (!redisClient) return;
  try {
    await redisClient.quit();
  } catch (e) {}
  redisClient = null;
}

async function recordActorMessage(actorId, text) {
  if (!actorId) return { duplicateCount: 0, timesIn24h: 0 };
  const r = makeClient();
  const hash = msgHash((text || '').slice(0, 200));
  const keyCount = `actor:${actorId}:msg:${hash}`;
  const keyTimes = `actor:${actorId}:times`;
  const now = Date.now();

  const count = await r.incr(keyCount);
  if (count === 1) {
    await r.expire(keyCount, 24 * 60 * 60);
  }

  await r.zadd(keyTimes, now, String(now));
  const minScore = now - 24 * 60 * 60 * 1000;
  await r.zremrangebyscore(keyTimes, 0, minScore - 1);
  const timesIn24h = await r.zcard(keyTimes);

  // also compute occurrences in a short window (default 60s)
  const windowMs = 60 * 1000;
  const windowMin = now - windowMs;
  const timesInWindow = await r.zcount(keyTimes, windowMin, now);

  return { duplicateCount: count, timesIn24h, timesInWindow };
}

async function isBlacklisted(actorId) {
  if (!actorId) return false;
  const r = makeClient();
  return await r.sismember('blacklist', actorId) === 1;
}

async function addBlacklist(actorId) {
  if (!actorId) return;
  const r = makeClient();
  await r.sadd('blacklist', actorId);
}

module.exports = {
  connect,
  disconnect,
  recordActorMessage,
  isBlacklisted,
  addBlacklist
};