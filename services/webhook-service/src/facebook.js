const crypto = require("crypto");

function parseSignature(headerValue) {
  if (!headerValue || typeof headerValue !== "string") {
    return null;
  }

  const [algorithm, signature] = headerValue.split("=");
  if (!algorithm || !signature) {
    return null;
  }

  return { algorithm, signature };
}

function verifyFacebookSignature(rawBodyBuffer, signatureHeader, appSecret) {
  const parsed = parseSignature(signatureHeader);
  if (!parsed) {
    return false;
  }

  if (parsed.algorithm !== "sha256") {
    return false;
  }

  const expectedSignature = crypto
    .createHmac("sha256", appSecret)
    .update(rawBodyBuffer)
    .digest("hex");

  const provided = Buffer.from(parsed.signature, "utf8");
  const expected = Buffer.from(expectedSignature, "utf8");

  if (provided.length !== expected.length) {
    return false;
  }

  return crypto.timingSafeEqual(provided, expected);
}

function verifyWebhookHandshake(query, verifyToken) {
  const mode = query["hub.mode"];
  const token = query["hub.verify_token"];
  const challenge = query["hub.challenge"];

  if (mode === "subscribe" && token === verifyToken) {
    return {
      ok: true,
      challenge: challenge || ""
    };
  }

  return {
    ok: false,
    challenge: ""
  };
}

module.exports = {
  verifyFacebookSignature,
  verifyWebhookHandshake
};
