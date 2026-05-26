const fs = require('fs');
const path = require('path');

// Replace map: old emoji format -> new [TAG] format
const replacements = [
  // Core service
  ['🚫 RATE_LIMIT_TRIGGERED:', '[CORE][RATE_LIMIT]'],
  ['🔍 spam_analysis:', '[CORE][SPAM]'],
  ['🤖 calling_ai:', '[CORE][AI] calling:'],
  ['🤖 ai_result:', '[CORE][AI] result:'],
  ['📋 decision:', '[CORE][DECISION]'],
  ['🚫 blacklisting_actor:', '[CORE][BLACKLIST]'],
  ['✅ publishing_command:', '[CORE][COMMAND] publish:'],
  
  // Backend API
  ['⚠️  idempotency_skip:', '[BACKEND][IDEMPOTENCY] skip:'],
  ['✓ idempotency_locked:', '[BACKEND][IDEMPOTENCY] locked:'],
  ['🔴 circuit_breaker_open:', '[BACKEND][CIRCUIT_BREAKER] open:'],
  ['🔄 executing_action:', '[BACKEND][ACTION] executing:'],
  ['✅ hide_comment_success:', '[BACKEND][ACTION] hide_comment_success:'],
  ['✅ reply_comment_success:', '[BACKEND][ACTION] reply_comment_success:'],
  ['✅ ban_user_success:', '[BACKEND][ACTION] ban_user_success:'],
  ['🚩 flagged_for_review:', '[BACKEND][ACTION] flagged_for_review:'],
  ['❌ action_error:', '[BACKEND][ERROR] action_error:'],
  ['💀 non_retryable_error:', '[BACKEND][DLQ] non_retryable_error:'],
  ['🔄 retryable_error:', '[BACKEND][RETRY] retryable_error:'],
  
  // Retry service
  ['💀 max_retries_reached:', '[RETRY][DLQ] max_retries_reached:'],
  ['⏱️  scheduling_retry:', '[RETRY][BACKOFF] scheduling:'],
  ['✅ publishing_send_retry:', '[RETRY][SEND] send_retry:'],
  ['❌ failed_to_publish_send_retry:', '[RETRY][DLQ] failed_to_publish_send_retry:'],
];

const files = [
  'd:/API/BT2/webhook-service/fb_api/services/core-service/src/consumer.js',
  'd:/API/BT2/webhook-service/fb_api/services/backend-api/src/index.js',
  'd:/API/BT2/webhook-service/fb_api/services/retry-service/src/index.js'
];

files.forEach(file => {
  try {
    let content = fs.readFileSync(file, 'utf-8');
    replacements.forEach(([old, replacement]) => {
      content = content.replace(new RegExp(old.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'g'), replacement);
    });
    fs.writeFileSync(file, content, 'utf-8');
    console.log(`✓ ${file}`);
  } catch (e) {
    console.error(`✗ ${file}: ${e.message}`);
  }
});

console.log('\nDone! Log format updated from emoji to [TAG] style.');
