#!/usr/bin/env node
// Periodic Uptime Kuma Push heartbeat for RPCStream.
// Reads KUMA_PUSH_URL / KUMA_HEARTBEAT_INTERVAL_SEC from the environment or a
// local untracked .env file. Never commit a real Push token.

import fs from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

function readEnvFile(path) {
  const out = {};
  let text;
  try {
    text = fs.readFileSync(path, 'utf8');
  } catch {
    return out;
  }
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    const eq = line.indexOf('=');
    if (eq <= 0) continue;
    const key = line.slice(0, eq).trim();
    let value = line.slice(eq + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) ||
        (value.startsWith("'") && value.endsWith("'"))) {
      value = value.slice(1, -1);
    }
    out[key] = value;
  }
  return out;
}

function isPlaceholder(url) {
  return !url || url.includes('REPLACE_WITH_PUSH_TOKEN') || url.includes('<token>');
}

function maskedOrigin(url) {
  try {
    const u = new URL(url);
    return `${u.protocol}//${u.host}/api/push/***`;
  } catch {
    return '(invalid URL)';
  }
}

async function sendHeartbeat(url) {
  const target = new URL(url);
  target.searchParams.set('status', 'up');
  target.searchParams.set('msg', 'rpcstream heartbeat');
  target.searchParams.set('ping', '');
  const res = await fetch(target, { method: 'GET', signal: AbortSignal.timeout(10_000) });
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}`);
  }
}

async function main() {
  const fileEnv = readEnvFile(process.env.KUMA_ENV_FILE || '.env');
  const rawURL = (process.env.KUMA_PUSH_URL || fileEnv.KUMA_PUSH_URL || '').trim();
  if (isPlaceholder(rawURL)) {
    console.error('kuma.heartbeat: KUMA_PUSH_URL is missing or still a placeholder; copy .env.example to .env and set the Push Monitor URL');
    process.exit(2);
  }
  const rawInterval = process.env.KUMA_HEARTBEAT_INTERVAL_SEC || fileEnv.KUMA_HEARTBEAT_INTERVAL_SEC || '90';
  const intervalSec = Number(rawInterval);
  if (!Number.isFinite(intervalSec) || intervalSec <= 0) {
    console.error(`kuma.heartbeat: invalid KUMA_HEARTBEAT_INTERVAL_SEC=${rawInterval}`);
    process.exit(2);
  }

  let stopped = false;
  let wake = null;
  const stop = () => {
    stopped = true;
    if (wake) wake();
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);

  console.log(`kuma.heartbeat: start target=${maskedOrigin(rawURL)} interval=${intervalSec}s`);
  while (!stopped) {
    const started = Date.now();
    try {
      await sendHeartbeat(rawURL);
      console.log(JSON.stringify({ event: 'kuma.heartbeat', ok: true, time: new Date().toISOString(), duration_ms: Date.now() - started }));
    } catch (err) {
      console.error(JSON.stringify({ event: 'kuma.heartbeat', ok: false, time: new Date().toISOString(), error: err?.message || String(err) }));
    }
    if (stopped) break;
    const waitMs = Math.max(0, intervalSec * 1000 - (Date.now() - started));
    await new Promise((resolve) => {
      const timer = setTimeout(resolve, waitMs);
      wake = () => { clearTimeout(timer); resolve(); };
    });
    wake = null;
  }
}

main().catch((err) => {
  console.error('kuma.heartbeat: fatal:', err?.message || err);
  process.exit(1);
});
