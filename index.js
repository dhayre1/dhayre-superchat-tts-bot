'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');
const { Readable } = require('stream');
const express = require('express');
const {
  Client,
  GatewayIntentBits,
  Events,
  ChannelType,
  AttachmentBuilder,
  EmbedBuilder,
} = require('discord.js');
const {
  joinVoiceChannel,
  createAudioPlayer,
  createAudioResource,
  AudioPlayerStatus,
  VoiceConnectionStatus,
  entersState,
  StreamType,
  NoSubscriberBehavior,
} = require('@discordjs/voice');

let WebSocketImpl = globalThis.WebSocket || null;
try {
  WebSocketImpl = require('ws');
} catch (_) {}

// ============================================================================
// ENVIRONMENT & CONSTANTS
// ============================================================================
const PORT = Number(process.env.PORT || 10000);
const DISCORD_TOKEN = (process.env.DISCORD_TOKEN || '').trim();
const DASHBOARD_PASSWORD = (process.env.DASHBOARD_PASSWORD || 'admin123').trim();
const SHARED_YOUTUBE_API_KEY = (process.env.YOUTUBE_API_KEY || '').trim();
const DEFAULT_GUILD_ID = (process.env.DEFAULT_GUILD_ID || '').trim();
const DEFAULT_TEXT_CHANNEL_ID = (process.env.DEFAULT_TEXT_CHANNEL_ID || '').trim();
const DEFAULT_VOICE_CHANNEL_ID = (process.env.DEFAULT_VOICE_CHANNEL_ID || '').trim();
const DEFAULT_YOUTUBE_CHANNEL_ID = (process.env.YOUTUBE_CHANNEL_ID || '').trim();
const DEFAULT_KICK_CHANNEL = (process.env.KICK_CHANNEL || '').trim();
const DEFAULT_KICK_CHATROOM_ID = (process.env.KICK_CHATROOM_ID || '').trim();
const VALKEY_URL = (process.env.VALKEY_URL || process.env.REDIS_URL || '').trim();
const VALKEY_KEY = 'dhayre:superchat_tts:store:v4';
const LEGACY_VALKEY_KEY = 'dhayre:superchat_tts:store:v3';
const LOCAL_CONFIG_PATH = path.join(__dirname, 'servers_config.json');

const AUTH_TOKENS = new Set();
const OAUTH_STATES = new Map();
const SSE_CLIENTS = new Set();
const BROWSER_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';
const YT_FETCH_HEADERS = {
  'User-Agent': BROWSER_UA,
  'Accept-Language': 'en-US,en;q=0.9',
  Cookie: 'SOCS=CAI; CONSENT=YES+cb.20240101-01-p0.en+FX+999',
};

// ============================================================================
// BULLETPROOF YOUTUBE & KICK AUTO-RESOLVERS
// ============================================================================
function extractYouTubeVideoId(input) {
  const raw = String(input || '').trim();
  if (!raw) return '';
  if (/^[a-zA-Z0-9_-]{11}$/.test(raw)) return raw;
  try {
    const u = new URL(raw);
    if (u.searchParams.get('v')) return u.searchParams.get('v').trim();
    const parts = u.pathname.split('/').filter(Boolean);
    for (const seg of ['live', 'shorts', 'embed']) {
      const idx = parts.indexOf(seg);
      if (idx !== -1 && parts[idx + 1] && /^[a-zA-Z0-9_-]{11}$/.test(parts[idx + 1])) {
        return parts[idx + 1].trim();
      }
    }
    if (u.hostname.includes('youtu.be') && parts[0] && /^[a-zA-Z0-9_-]{11}$/.test(parts[0])) {
      return parts[0].trim();
    }
  } catch (_) {}
  const m = raw.match(/(?:v=|\/live\/|youtu\.be\/)([a-zA-Z0-9_-]{11})/);
  return m ? m[1] : '';
}

async function resolveYouTubeInput(input) {
  const raw = String(input || '').trim();
  if (!raw) throw new Error('Enter a YouTube @handle, channel URL, or UC... Channel ID');
  if (/^UC[a-zA-Z0-9_-]{20,}$/.test(raw)) {
    return { channelId: raw, channelTitle: '' };
  }
  let targetUrl = raw;
  if (!/^https?:\/\//i.test(targetUrl)) {
    const handle = targetUrl.startsWith('@') ? targetUrl : `@${targetUrl.replace(/^\/+/, '')}`;
    targetUrl = `https://www.youtube.com/${handle}`;
  }
  const res = await fetch(targetUrl, { headers: YT_FETCH_HEADERS, redirect: 'follow' });
  if (!res.ok) throw new Error(`Could not fetch YouTube channel (HTTP ${res.status})`);
  const html = await res.text();
  const idMatch =
    html.match(/"externalId":"(UC[a-zA-Z0-9_-]{20,})"/) ||
    html.match(/"channelId":"(UC[a-zA-Z0-9_-]{20,})"/) ||
    html.match(/https:\/\/www\.youtube\.com\/channel\/(UC[a-zA-Z0-9_-]{20,})/);
  if (!idMatch) throw new Error('Could not find YouTube Channel ID from that link/handle');
  const titleMatch = html.match(/<meta property="og:title" content="([^"]+)"/);
  return { channelId: idMatch[1], channelTitle: titleMatch ? titleMatch[1] : '' };
}

// Layer 1: Zero-quota HTML check (/channel/<id>/live + /streams with SOCS consent cookie)
async function detectLiveVideoIdZeroQuota(channelId) {
  if (!channelId) return '';
  try {
    const liveUrl = `https://www.youtube.com/channel/${encodeURIComponent(channelId)}/live`;
    const res = await fetch(liveUrl, { headers: YT_FETCH_HEADERS, redirect: 'follow' });
    if (res.ok) {
      const fromFinalUrl = extractYouTubeVideoId(res.url);
      const html = await res.text();
      const isLiveNow =
        /"isLiveNow"\s*:\s*true/.test(html) ||
        /"liveBroadcastDetails"\s*:\s*\{[^}]*"isLiveNow"\s*:\s*true/.test(html);

      if (isLiveNow) {
        if (fromFinalUrl) return fromFinalUrl;
        const canon = html.match(/<link rel="canonical" href="https:\/\/www\.youtube\.com\/watch\?v=([a-zA-Z0-9_-]{11})"/);
        if (canon) return canon[1];
        const vid = html.match(/"videoId"\s*:\s*"([a-zA-Z0-9_-]{11})"/);
        if (vid) return vid[1];
      }
    }
  } catch (err) {
    console.warn(`[YouTube] /live check error for ${channelId}:`, err.message);
  }

  // Fallback HTML check: /channel/<id>/streams tab (looks for LIVE badge next to videoId)
  try {
    const streamsUrl = `https://www.youtube.com/channel/${encodeURIComponent(channelId)}/streams`;
    const res = await fetch(streamsUrl, { headers: YT_FETCH_HEADERS, redirect: 'follow' });
    if (res.ok) {
      const html = await res.text();
      const liveBlock = html.match(/"videoId":"([a-zA-Z0-9_-]{11})"[\s\S]{0,1800}?"style":"LIVE"/);
      if (liveBlock) return liveBlock[1];
    }
  } catch (_) {}

  return '';
}

// Layer 2: Official Uploads Playlist (UU...) + RSS + 1-unit videos.list batch check (2 units total, ZERO Search Queries quota!)
async function detectLiveVideoIdViaApi(channelId, apiKey, accessToken) {
  if (!channelId || (!apiKey && !accessToken)) return { videoId: '', error: null };
  try {
    const keyParam = apiKey ? `&key=${encodeURIComponent(apiKey)}` : '';
    const headers = (!apiKey && accessToken) ? { Authorization: `Bearer ${accessToken}` } : {};
    const idSet = new Set();

    // 2a. Official Uploads Playlist (replace leading UC -> UU): updates INSTANTLY when streamer goes live (1 unit)
    if (channelId.startsWith('UC') && channelId.length > 2) {
      const uploadsPlaylistId = 'UU' + channelId.slice(2);
      try {
        const plUrl = `https://www.googleapis.com/youtube/v3/playlistItems?part=contentDetails&playlistId=${encodeURIComponent(uploadsPlaylistId)}&maxResults=8${keyParam}`;
        const plRes = await fetch(plUrl, { headers });
        const plData = await plRes.json();
        if (plData.error) {
          console.warn(`[YouTube] playlistItems error for ${channelId}:`, plData.error.message);
        } else if (Array.isArray(plData.items)) {
          for (const it of plData.items) {
            const vid = it.contentDetails?.videoId;
            if (vid) idSet.add(vid);
          }
        }
      } catch (_) {}
    }

    // 2b. Also merge RSS feed IDs (0 units) as backup
    try {
      const rssRes = await fetch(`https://www.youtube.com/feeds/videos.xml?channel_id=${encodeURIComponent(channelId)}`, {
        headers: { 'User-Agent': BROWSER_UA },
      });
      if (rssRes.ok) {
        const xml = await rssRes.text();
        for (const m of xml.matchAll(/<yt:videoId>([a-zA-Z0-9_-]{11})<\/yt:videoId>/g)) {
          idSet.add(m[1]);
          if (idSet.size >= 12) break;
        }
      }
    } catch (_) {}

    const ids = [...idSet].slice(0, 12);
    if (!ids.length) return { videoId: '', error: null };

    const url = `https://www.googleapis.com/youtube/v3/videos?part=liveStreamingDetails,snippet&id=${encodeURIComponent(ids.join(','))}${keyParam}`;
    const res = await fetch(url, { headers });
    const data = await res.json();
    if (data.error) {
      return { videoId: '', error: data.error.message || `HTTP ${res.status}` };
    }
    const liveItem = (data.items || []).find((it) => {
      const d = it.liveStreamingDetails;
      const status = it.snippet?.liveBroadcastContent;
      return status === 'live' && d && d.actualStartTime && !d.actualEndTime && d.activeLiveChatId;
    });
    if (liveItem) {
      console.log(`[YouTube] Detected LIVE stream ${liveItem.id} for ${channelId}: ${liveItem.snippet?.title || ''}`);
    }
    return { videoId: liveItem?.id || '', error: null };
  } catch (err) {
    return { videoId: '', error: err.message };
  }
}

function extractKickSlug(input) {
  const raw = String(input || '').trim();
  if (!raw) return '';
  try {
    if (/^https?:\/\//i.test(raw)) {
      const u = new URL(raw);
      return u.pathname.split('/').filter(Boolean)[0] || '';
    }
  } catch (_) {}
  return raw.replace(/^@/, '').replace(/^\/+/, '').split('/')[0];
}

async function resolveKickChannel(input) {
  const slug = extractKickSlug(input);
  if (!slug) throw new Error('Enter a Kick username or link');
  const res = await fetch(`https://kick.com/api/v2/channels/${encodeURIComponent(slug)}`, {
    headers: { 'User-Agent': BROWSER_UA, Accept: 'application/json' },
  });
  if (!res.ok) throw new Error(`Kick lookup failed (HTTP ${res.status})`);
  const data = await res.json();
  return {
    channelSlug: data.slug || slug,
    chatroomId: String(data.chatroom?.id || ''),
    broadcasterUserId: String(data.user_id || data.user?.id || ''),
  };
}

// ============================================================================
// ZERO-DEPENDENCY VALKEY / REDIS RESP CLIENT
// ============================================================================
function encodeRespCommand(args) {
  let out = `*${args.length}\r\n`;
  for (const arg of args) {
    const buf = Buffer.from(String(arg), 'utf8');
    out += `$${buf.length}\r\n${buf.toString('utf8')}\r\n`;
  }
  return out;
}

function sendValkeyCommand(connectionUrl, args) {
  return new Promise((resolve, reject) => {
    let parsed;
    try { parsed = new URL(connectionUrl); } catch (err) { return reject(err); }
    const useTls = parsed.protocol === 'rediss:';
    const host = parsed.hostname;
    const port = Number(parsed.port || 6379);
    const password = parsed.password ? decodeURIComponent(parsed.password) : '';
    const username = parsed.username ? decodeURIComponent(parsed.username) : '';

    const socket = useTls
      ? tls.connect({ host, port, servername: host })
      : net.connect({ host, port });

    let buffer = Buffer.alloc(0);
    let settled = false;
    const commands = [];
    if (password) commands.push(username ? ['AUTH', username, password] : ['AUTH', password]);
    commands.push(args);

    let responsesNeeded = commands.length;
    let lastValue = null;

    const finish = (err, val) => {
      if (settled) return;
      settled = true;
      try { socket.destroy(); } catch (_) {}
      if (err) reject(err);
      else resolve(val);
    };

    socket.setTimeout(8000, () => finish(new Error('Valkey timed out')));
    socket.on('error', (err) => finish(err));

    const tryParse = () => {
      while (responsesNeeded > 0) {
        const idx = buffer.indexOf('\r\n');
        if (idx === -1) return;
        const prefix = buffer[0];
        if (prefix === 43 || prefix === 58) {
          lastValue = buffer.slice(1, idx).toString('utf8');
          buffer = buffer.slice(idx + 2);
          responsesNeeded--;
        } else if (prefix === 45) {
          return finish(new Error(`Valkey error: ${buffer.slice(1, idx).toString('utf8')}`));
        } else if (prefix === 36) {
          const len = parseInt(buffer.slice(1, idx).toString('utf8'), 10);
          if (len === -1) {
            lastValue = null;
            buffer = buffer.slice(idx + 2);
            responsesNeeded--;
          } else {
            const total = idx + 2 + len + 2;
            if (buffer.length < total) return;
            lastValue = buffer.slice(idx + 2, idx + 2 + len).toString('utf8');
            buffer = buffer.slice(total);
            responsesNeeded--;
          }
        } else {
          return finish(new Error('Unexpected Valkey response'));
        }
      }
      if (responsesNeeded === 0) finish(null, lastValue);
    };

    socket.on('data', (chunk) => { buffer = Buffer.concat([buffer, chunk]); tryParse(); });
    socket.on('connect', () => { for (const cmd of commands) socket.write(encodeRespCommand(cmd)); });
  });
}

// ============================================================================
// PERSISTENT MULTI-SERVER STORE
// ============================================================================
const store = {
  shared: {
    youtubeClientId: (process.env.YOUTUBE_CLIENT_ID || '').trim(),
    youtubeClientSecret: (process.env.YOUTUBE_CLIENT_SECRET || '').trim(),
    kickClientId: (process.env.KICK_CLIENT_ID || '').trim(),
    kickClientSecret: (process.env.KICK_CLIENT_SECRET || '').trim(),
    youtubeTokens: null,
    youtubeExhaustedDay: '',
    youtubeBackupClients: [],
  },
  servers: {},
};

let persistenceMode = 'defaults';

function createDefaultServerConfig(guildId) {
  const isDefault = Boolean(DEFAULT_GUILD_ID && guildId === DEFAULT_GUILD_ID);
  return {
    discord: {
      voiceChannelId: isDefault ? DEFAULT_VOICE_CHANNEL_ID : '',
      textChannelId: isDefault ? DEFAULT_TEXT_CHANNEL_ID : '',
      autoJoinOnLive: true,
      autoLeaveOnEnd: true,
      autoPostCsv: true,
    },
    youtube: {
      enabled: isDefault && Boolean(DEFAULT_YOUTUBE_CHANNEL_ID),
      channelId: isDefault ? DEFAULT_YOUTUBE_CHANNEL_ID : '',
      channelLabel: '',
      liveVideoId: '',
      apiKey: '',
      clientId: '',
      clientSecret: '',
      youtubeTokens: null,
    },
    kick: {
      enabled: isDefault && Boolean(DEFAULT_KICK_CHATROOM_ID),
      channelSlug: isDefault ? DEFAULT_KICK_CHANNEL : '',
      chatroomId: isDefault ? DEFAULT_KICK_CHATROOM_ID : '',
      clientId: '',
      clientSecret: '',
    },
    streamelements: { enabled: false, jwt: '' },
    audio: {
      sfxPreset: 'royal_fanfare',
      customSfxUrl: '',
      ttsLang: 'en-IN',
      minSuperchatAmount: 0,
      volume: 0.9,
      ttsSpeed: 1.0,
      alertPrefix: '{author} sent {amount}.',
      ttsEnabled: true,
      readMemberships: true,
      readKickAlerts: true,
    },
    mod: {
      enabled: false,
      blockLinks: true,
      blockCaps: false,
      blockSpam: true,
      bannedWords: [],
      autoCommentEnabled: false,
      autoCommentIntervalMin: 5,
      autoComments: [],
      commands: [],
      kickBroadcasterUserId: '',
      kickTokens: null,
    },
    history: [],
  };
}

function mergeServerConfig(guildId, incoming) {
  const base = createDefaultServerConfig(guildId);
  if (!incoming || typeof incoming !== 'object') return base;
  return {
    discord: { ...base.discord, ...(incoming.discord || {}) },
    youtube: { ...base.youtube, ...(incoming.youtube || {}) },
    kick: { ...base.kick, ...(incoming.kick || {}) },
    streamelements: { ...base.streamelements, ...(incoming.streamelements || {}) },
    audio: { ...base.audio, ...(incoming.audio || {}) },
    mod: {
      ...base.mod,
      ...(incoming.mod || {}),
      bannedWords: Array.isArray(incoming.mod?.bannedWords) ? incoming.mod.bannedWords : base.mod.bannedWords,
      autoComments: Array.isArray(incoming.mod?.autoComments) ? incoming.mod.autoComments : base.mod.autoComments,
      commands: Array.isArray(incoming.mod?.commands) ? incoming.mod.commands : base.mod.commands,
    },
    history: Array.isArray(incoming.history) ? incoming.history.slice(0, 50) : [],
  };
}

function ensureServerConfig(guildId) {
  if (!store.servers[guildId]) store.servers[guildId] = createDefaultServerConfig(guildId);
  return store.servers[guildId];
}

function applyLoadedSnapshot(parsed) {
  if (!parsed || typeof parsed !== 'object') return;
  if (parsed.shared && typeof parsed.shared === 'object') {
    store.shared = { ...store.shared, ...parsed.shared };
    if (!Array.isArray(store.shared.youtubeBackupClients)) store.shared.youtubeBackupClients = [];
  }
  if (parsed.servers && typeof parsed.servers === 'object') {
    for (const [gid, cfg] of Object.entries(parsed.servers)) {
      store.servers[gid] = mergeServerConfig(gid, cfg);
    }
  }
}

async function loadPersistentStore() {
  persistenceMode = 'defaults';
  if (VALKEY_URL) {
    try {
      let raw = await sendValkeyCommand(VALKEY_URL, ['GET', VALKEY_KEY]);
      if (!raw) raw = await sendValkeyCommand(VALKEY_URL, ['GET', LEGACY_VALKEY_KEY]);
      if (raw) {
        applyLoadedSnapshot(JSON.parse(raw));
        persistenceMode = 'Valkey Auto-Save';
      } else {
        persistenceMode = 'Valkey Ready';
      }
    } catch (err) {
      console.warn('[Persist] Valkey load skipped:', err.message);
    }
  }
  if (persistenceMode === 'defaults' && process.env.SERVERS_CONFIG_JSON) {
    try {
      applyLoadedSnapshot(JSON.parse(process.env.SERVERS_CONFIG_JSON));
      persistenceMode = 'ENV Backup';
    } catch (_) {}
  }
  if ((persistenceMode === 'defaults' || persistenceMode === 'Valkey Ready') && fs.existsSync(LOCAL_CONFIG_PATH)) {
    try { applyLoadedSnapshot(JSON.parse(fs.readFileSync(LOCAL_CONFIG_PATH, 'utf8'))); } catch (_) {}
  }
  if (DEFAULT_GUILD_ID) ensureServerConfig(DEFAULT_GUILD_ID);
  console.log(`[Persist] Loaded multi-server config (${persistenceMode}) — ${Object.keys(store.servers).length} server(s)`);
}

let saveTimer = null;
function schedulePersist() {
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(async () => {
    const serialized = JSON.stringify(store);
    try { fs.writeFileSync(LOCAL_CONFIG_PATH, serialized, 'utf8'); } catch (_) {}
    if (VALKEY_URL) {
      try {
        await sendValkeyCommand(VALKEY_URL, ['SET', VALKEY_KEY, serialized]);
        persistenceMode = 'Valkey Auto-Save';
      } catch (err) {
        console.warn('[Persist] Valkey save error:', err.message);
      }
    }
  }, 300);
}

// ============================================================================
// BUILT-IN SFX SYNTHESIZER
// ============================================================================
function synthesizeWav(notes) {
  const sampleRate = 24000;
  const totalSec = notes.reduce((acc, n) => Math.max(acc, n.start + n.dur), 0.5);
  const totalSamples = Math.ceil(totalSec * sampleRate);
  const dataSize = totalSamples * 2;
  const buf = Buffer.alloc(44 + dataSize);
  buf.write('RIFF', 0); buf.writeUInt32LE(36 + dataSize, 4); buf.write('WAVE', 8);
  buf.write('fmt ', 12); buf.writeUInt32LE(16, 16); buf.writeUInt16LE(1, 20); buf.writeUInt16LE(1, 22);
  buf.writeUInt32LE(sampleRate, 24); buf.writeUInt32LE(sampleRate * 2, 28); buf.writeUInt16LE(2, 32); buf.writeUInt16LE(16, 34);
  buf.write('data', 36); buf.writeUInt32LE(dataSize, 40);
  for (let i = 0; i < totalSamples; i++) {
    const t = i / sampleRate;
    let s = 0;
    for (const n of notes) {
      if (t >= n.start && t < n.start + n.dur) {
        const lt = t - n.start;
        const env = Math.min(1, lt / 0.015) * Math.exp(-3.2 * (lt / n.dur));
        s += Math.sin(2 * Math.PI * n.freq * lt) * (n.amp || 0.35) * env;
      }
    }
    buf.writeInt16LE(Math.round(Math.max(-1, Math.min(1, s)) * 32767), 44 + i * 2);
  }
  return buf;
}

const SFX_BUFFERS = {
  royal_fanfare: synthesizeWav([
    { freq: 523.25, start: 0.0, dur: 0.16, amp: 0.38 },
    { freq: 659.25, start: 0.14, dur: 0.16, amp: 0.38 },
    { freq: 783.99, start: 0.28, dur: 0.18, amp: 0.4 },
    { freq: 1046.5, start: 0.44, dur: 0.45, amp: 0.42 },
  ]),
  cash_register: synthesizeWav([
    { freq: 1318.5, start: 0.0, dur: 0.09, amp: 0.35 },
    { freq: 2093.0, start: 0.09, dur: 0.42, amp: 0.42 },
    { freq: 2637.0, start: 0.11, dur: 0.38, amp: 0.25 },
  ]),
  arcade_coin: synthesizeWav([
    { freq: 987.77, start: 0.0, dur: 0.1, amp: 0.4 },
    { freq: 1318.51, start: 0.1, dur: 0.35, amp: 0.42 },
  ]),
  scifi_chime: synthesizeWav([
    { freq: 440, start: 0.0, dur: 0.25, amp: 0.3 },
    { freq: 880, start: 0.08, dur: 0.3, amp: 0.35 },
    { freq: 1320, start: 0.16, dur: 0.4, amp: 0.32 },
  ]),
};

// ============================================================================
// SIMULTANEOUS PER-GUILD RUNTIME MANAGER
// ============================================================================
const runtimes = new Map();

function createFreshSession() {
  return {
    startedAt: new Date().toISOString(),
    currencyTotals: {},
    superchatCount: 0,
    membershipCount: 0,
    kickSubCount: 0,
    alerts: [],
  };
}

function getRuntime(guildId) {
  ensureServerConfig(guildId);
  if (!runtimes.has(guildId)) {
    const player = createAudioPlayer({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    const rt = {
      guildId,
      connection: null,
      voiceChannelId: null,
      voiceChannelName: null,
      player,
      queue: [],
      speaking: false,
      platforms: {
        youtube: {
          status: 'offline',
          message: 'Off Stream — auto-watching for live',
          liveChatId: null,
          activeVideoId: null,
          nextPageToken: null,
          pollTimer: null,
          lastApiSearchAt: 0,
          lastLiveCheckAt: 0,
          lastVcRetryAt: 0,
          itApiKey: null,
          itContinuation: null,
          itClientVersion: '2.20261201.01.00',
          itInitialized: false,
          itFailCount: 0,
          seenIds: new Set(),
        },
        kick: { status: 'offline', message: 'Not connected', ws: null, pingTimer: null, reconnectTimer: null },
        streamelements: { status: 'offline', message: 'Disabled' },
      },
      autoCommentTimer: null,
      autoCommentIdx: 0,
      commandCooldowns: new Map(),
      spamTracker: new Map(),
      spamStrikes: new Map(),
      session: createFreshSession(),
      activity: [],
    };
    player.on(AudioPlayerStatus.Idle, () => { rt.speaking = false; processAudioQueue(rt); });
    player.on('error', (err) => { rt.speaking = false; addActivity(rt, 'error', 'Audio error', err.message); processAudioQueue(rt); });
    runtimes.set(guildId, rt);
  }
  return runtimes.get(guildId);
}

const SYSTEM_LOGS = [];
function pushSystemLog(level, scope, title, detail = '') {
  SYSTEM_LOGS.unshift({
    ts: new Date().toISOString(),
    level: level || 'system',
    scope: scope || 'Bot',
    title: String(title || ''),
    detail: String(detail || ''),
  });
  if (SYSTEM_LOGS.length > 250) SYSTEM_LOGS.length = 250;
}

function addActivity(rt, type, title, detail = '') {
  rt.activity.unshift({ ts: new Date().toISOString(), type, title, detail });
  if (rt.activity.length > 60) rt.activity.length = 60;
  const gName = discordClient.guilds.cache.get(rt.guildId)?.name || 'Server';
  pushSystemLog(type || 'system', gName, title, detail);
  broadcastState();
}

// ============================================================================
// INDEPENDENT VOICE & AUDIO QUEUE PER SERVER
// ============================================================================
async function connectGuildVoice(guildId, requestedChannelId) {
  const guild = discordClient.guilds.cache.get(guildId);
  if (!guild) throw new Error('Bot is not in that Discord server');
  const cfg = ensureServerConfig(guildId);
  const targetId = requestedChannelId || cfg.discord.voiceChannelId;
  if (!targetId) throw new Error('Pick a Voice Channel first');
  const channel = guild.channels.cache.get(targetId);
  if (!channel || (channel.type !== ChannelType.GuildVoice && channel.type !== ChannelType.GuildStageVoice)) {
    throw new Error('Selected Voice Channel not found');
  }
  const rt = getRuntime(guildId);
  if (rt.connection && rt.voiceChannelId === channel.id) return channel.name;
  if (rt.connection) { try { rt.connection.destroy(); } catch (_) {} }

  const connection = joinVoiceChannel({
    channelId: channel.id,
    guildId: guild.id,
    adapterCreator: guild.voiceAdapterCreator,
    selfDeaf: true,
  });
  await entersState(connection, VoiceConnectionStatus.Ready, 15_000);
  connection.subscribe(rt.player);

  connection.on(VoiceConnectionStatus.Disconnected, () => {
    rt.connection = null;
    rt.voiceChannelId = null;
    rt.voiceChannelName = null;
    rt.speaking = false;
    broadcastState();
  });

  rt.connection = connection;
  rt.voiceChannelId = channel.id;
  rt.voiceChannelName = channel.name;
  addActivity(rt, 'system', `Joined VC: ${channel.name}`);
  broadcastState();
  return channel.name;
}

function disconnectGuildVoice(guildId) {
  const rt = getRuntime(guildId);
  if (rt.connection) { try { rt.connection.destroy(); } catch (_) {} }
  rt.connection = null;
  rt.voiceChannelId = null;
  rt.voiceChannelName = null;
  rt.speaking = false;
  rt.queue = [];
  try { rt.player.stop(true); } catch (_) {}
  addActivity(rt, 'system', 'Left Voice Channel');
  broadcastState();
}

async function fetchTtsBuffer(text, lang = 'en-IN', speed = 1.0) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim().slice(0, 200);
  if (!clean) return null;
  const ttsspeed = speed < 0.8 ? 0.5 : 1;
  const url = `https://translate.google.com/translate_tts?ie=UTF-8&q=${encodeURIComponent(clean)}&tl=${encodeURIComponent(lang)}&client=tw-ob&ttsspeed=${ttsspeed}`;
  const res = await fetch(url, { headers: { 'User-Agent': BROWSER_UA } });
  if (!res.ok) throw new Error(`TTS HTTP ${res.status}`);
  return Buffer.from(await res.arrayBuffer());
}

async function processAudioQueue(rt) {
  if (rt.speaking || rt.queue.length === 0) { broadcastState(); return; }
  const cfg = ensureServerConfig(rt.guildId);
  if (!rt.connection) {
    if (cfg.discord.voiceChannelId) {
      try { await connectGuildVoice(rt.guildId, cfg.discord.voiceChannelId); }
      catch (err) { rt.queue = []; addActivity(rt, 'error', 'Voice join failed', err.message); broadcastState(); return; }
    } else { rt.queue = []; broadcastState(); return; }
  }
  const item = rt.queue.shift();
  rt.speaking = true;
  broadcastState();
  try {
    let resource = null;
    if (item.kind === 'sfx-buffer' && item.buffer) {
      resource = createAudioResource(Readable.from(item.buffer), { inputType: StreamType.Arbitrary, inlineVolume: true });
    } else if (item.kind === 'url' && item.url) {
      const res = await fetch(item.url);
      if (res.ok) resource = createAudioResource(Readable.from(Buffer.from(await res.arrayBuffer())), { inputType: StreamType.Arbitrary, inlineVolume: true });
    } else if (item.kind === 'tts' && item.text) {
      const buf = await fetchTtsBuffer(item.text, cfg.audio.ttsLang || 'en-IN', cfg.audio.ttsSpeed || 1.0);
      if (buf) resource = createAudioResource(Readable.from(buf), { inputType: StreamType.Arbitrary, inlineVolume: true });
    }
    if (resource) {
      if (resource.volume) resource.volume.setVolume(Math.max(0.05, Math.min(2, Number(cfg.audio.volume ?? 0.9))));
      rt.player.play(resource);
    } else { rt.speaking = false; processAudioQueue(rt); }
  } catch (err) {
    rt.speaking = false;
    addActivity(rt, 'error', 'Audio error', err.message);
    processAudioQueue(rt);
  }
}

async function triggerServerAlert(guildId, alert) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const amountNum = Number(alert.amount || 0);
  const currency = alert.currency || 'INR';
  const amountText = alert.amountText || (amountNum > 0 ? `${currency} ${amountNum}` : '');

  if (alert.type === 'superchat') {
    rt.session.superchatCount += 1;
    if (amountNum > 0) rt.session.currencyTotals[currency] = (rt.session.currencyTotals[currency] || 0) + amountNum;
  } else if (alert.type === 'membership') rt.session.membershipCount += 1;
  else if (alert.type === 'kick') rt.session.kickSubCount += 1;

  rt.session.alerts.push({
    ts: new Date().toISOString(),
    platform: alert.platform || 'youtube',
    type: alert.type || 'superchat',
    author: alert.author || 'Viewer',
    amount: amountNum,
    currency,
    amountText,
    message: alert.message || '',
  });

  addActivity(
    rt,
    alert.type === 'kick' ? 'kick' : (alert.type === 'membership' ? 'member' : 'superchat'),
    `${alert.author || 'Viewer'} ${amountText ? `(${amountText})` : ''}`.trim(),
    alert.message || ''
  );

  const guild = discordClient.guilds.cache.get(guildId);
  if (guild && cfg.discord.textChannelId) {
    const ch = guild.channels.cache.get(cfg.discord.textChannelId);
    if (ch && ch.isTextBased()) {
      const embed = new EmbedBuilder()
        .setColor(alert.type === 'kick' ? 0x53fc18 : (alert.type === 'membership' ? 0x22c55e : 0xf59e0b))
        .setTitle(`${alert.author || 'Viewer'}${amountText ? ` — ${amountText}` : ''}`)
        .setDescription(alert.message || 'Thank you for supporting the stream!')
        .setFooter({ text: `Dhayre Alert Studio • ${(alert.platform || 'Alert').toUpperCase()}` })
        .setTimestamp();
      ch.send({ embeds: [embed] }).catch(() => {});
    }
  }

  if (alert.type === 'superchat' && amountNum > 0 && amountNum < Number(cfg.audio.minSuperchatAmount || 0)) return;
  if (alert.type === 'membership' && !cfg.audio.readMemberships) return;
  if (alert.type === 'kick' && !cfg.audio.readKickAlerts) return;

  const preset = cfg.audio.sfxPreset || 'royal_fanfare';
  if (preset === 'custom' && cfg.audio.customSfxUrl) rt.queue.push({ kind: 'url', url: cfg.audio.customSfxUrl });
  else if (preset !== 'none' && SFX_BUFFERS[preset]) rt.queue.push({ kind: 'sfx-buffer', buffer: SFX_BUFFERS[preset] });

  if (cfg.audio.ttsEnabled) {
    const template = cfg.audio.alertPrefix || '{author} sent {amount}.';
    const prefix = template
      .replace(/\{author\}/gi, alert.author || 'Viewer')
      .replace(/\{amount\}/gi, amountText || 'an alert');
    rt.queue.push({ kind: 'tts', text: `${prefix} ${alert.message || ''}`.trim() });
  }
  processAudioQueue(rt);
}

// ============================================================================
// CSV & SESSION END
// ============================================================================
function buildCsvFromAlerts(alerts) {
  const esc = (v) => `"${String(v ?? '').replace(/"/g, '""')}"`;
  const lines = ['Timestamp,Platform,Type,Author,Amount,Currency,Display Amount,Message'];
  for (const a of alerts || []) {
    lines.push([esc(a.ts), esc(a.platform), esc(a.type), esc(a.author), esc(a.amount), esc(a.currency), esc(a.amountText), esc(a.message)].join(','));
  }
  return lines.join('\n');
}

async function endServerSession(guildId) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const entry = {
    id: `sess_${Date.now()}`,
    endedAt: new Date().toISOString(),
    currencyTotals: { ...rt.session.currencyTotals },
    superchatCount: rt.session.superchatCount,
    membershipCount: rt.session.membershipCount,
    kickSubCount: rt.session.kickSubCount,
    alertCount: rt.session.alerts.length,
    alerts: [...rt.session.alerts],
  };
  cfg.history.unshift(entry);
  if (cfg.history.length > 50) cfg.history.length = 50;
  schedulePersist();

  if (cfg.discord.autoPostCsv && cfg.discord.textChannelId && entry.alertCount > 0) {
    const guild = discordClient.guilds.cache.get(guildId);
    const ch = guild?.channels.cache.get(cfg.discord.textChannelId);
    if (ch && ch.isTextBased()) {
      const file = new AttachmentBuilder(Buffer.from(buildCsvFromAlerts(entry.alerts), 'utf8'), {
        name: `stream-earnings-${guild.id}-${Date.now()}.csv`,
      });
      ch.send({
        content: `Stream ended — **${entry.superchatCount}** Super Chats, **${entry.membershipCount}** Members, **${entry.kickSubCount}** Kick Alerts.`,
        files: [file],
      }).catch(() => {});
    }
  }
  rt.session = createFreshSession();
  if (rt.autoCommentTimer) { clearInterval(rt.autoCommentTimer); rt.autoCommentTimer = null; }
  addActivity(rt, 'system', 'Stream ended — bot stopped & earnings saved');
  if (cfg.discord.autoLeaveOnEnd && rt.connection) disconnectGuildVoice(guildId);
  broadcastState();
  return entry;
}

// ============================================================================
// PER-SERVER OAUTH & LIVE CHAT RESOLUTION + POSTING
// ============================================================================
const EXHAUSTED_API_KEYS = new Map(); // apiKey -> timestamp when marked quotaExceeded

function getYoutubeApiKeyPool(cfg) {
  const raw = [cfg?.youtube?.apiKey || '', SHARED_YOUTUBE_API_KEY || ''].filter(Boolean).join(',');
  const list = raw.split(/[,\r\n\s]+/).map((k) => k.trim()).filter(Boolean);
  return [...new Set(list)];
}

function getEffectiveYoutubeApiKey(cfg) {
  const pool = getYoutubeApiKeyPool(cfg);
  if (!pool.length) return '';
  const now = Date.now();
  // Prefer a key not marked exhausted within the last 3 hours
  const fresh = pool.find((k) => now - (EXHAUSTED_API_KEYS.get(k) || 0) > 3 * 3600_000);
  return fresh || pool[0];
}

function markApiKeyQuotaExceeded(apiKey) {
  if (!apiKey) return;
  EXHAUSTED_API_KEYS.set(apiKey, Date.now());
  console.warn(`[YouTube] API key ...${apiKey.slice(-6)} hit quota — rotating to next key if available`);
}

// Tracks daily YouTube write units (50u per chat reply / delete / timeout) per OAuth bucket
const DAILY_WRITE_UNITS = new Map(); // bucketKey -> { day, units }
function getQuotaDayKey() {
  // YouTube resets at midnight Pacific Time (UTC-8)
  return new Date(Date.now() - 8 * 3600_000).toISOString().slice(0, 10);
}
function getWriteBucketKey(guildId) {
  const cfg = ensureServerConfig(guildId);
  return cfg.youtube.youtubeTokens?.access_token ? `guild:${guildId}` : 'shared';
}
function recordYoutubeWriteUnits(guildId, units = 50) {
  const key = getWriteBucketKey(guildId);
  const day = getQuotaDayKey();
  const cur = DAILY_WRITE_UNITS.get(key);
  if (!cur || cur.day !== day) DAILY_WRITE_UNITS.set(key, { day, units });
  else cur.units += units;
}
function getDailyYoutubeWriteUnits(guildId) {
  const key = getWriteBucketKey(guildId);
  const day = getQuotaDayKey();
  const cur = DAILY_WRITE_UNITS.get(key);
  return cur && cur.day === day ? cur.units : 0;
}

function getEffectiveYoutubeOAuthCreds(guildId) {
  const cfg = guildId ? ensureServerConfig(guildId) : null;
  if (cfg?.youtube?.clientId && cfg?.youtube?.clientSecret) {
    return { clientId: cfg.youtube.clientId.trim(), clientSecret: cfg.youtube.clientSecret.trim() };
  }
  return { clientId: store.shared.youtubeClientId.trim(), clientSecret: store.shared.youtubeClientSecret.trim() };
}

function getEffectiveKickOAuthCreds(guildId) {
  const cfg = guildId ? ensureServerConfig(guildId) : null;
  if (cfg?.kick?.clientId && cfg?.kick?.clientSecret) {
    return { clientId: cfg.kick.clientId.trim(), clientSecret: cfg.kick.clientSecret.trim() };
  }
  return { clientId: store.shared.kickClientId.trim(), clientSecret: store.shared.kickClientSecret.trim() };
}

async function refreshTokenWithCreds(t, creds, onUpdate, onRevoke, label) {
  if (!t || !t.access_token) return null;
  if (t.expiry_date && Date.now() < t.expiry_date - 60_000) return t.access_token;
  if (!t.refresh_token || !creds?.clientId || !creds?.clientSecret) return null;
  try {
    const res = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST',
      body: new URLSearchParams({
        client_id: creds.clientId,
        client_secret: creds.clientSecret,
        refresh_token: t.refresh_token,
        grant_type: 'refresh_token',
      }),
    });
    const data = await res.json();
    if (data.access_token) {
      const updated = { ...t, access_token: data.access_token, expiry_date: Date.now() + Number(data.expires_in || 3600) * 1000 };
      onUpdate(updated);
      schedulePersist();
      return data.access_token;
    }
    if (data.error === 'invalid_grant') {
      console.warn(`[YouTube OAuth] Refresh token revoked/expired (${label}) — clearing stale token`);
      onRevoke();
      schedulePersist();
      broadcastState();
    }
  } catch (_) {}
  return null;
}

const OAUTH_QUOTA_REST_MS = 30 * 60_000; // Re-probe resting project every 30 min (no hardcoded reset clock!)

function getConnectedYoutubeProjectCount(guildId) {
  const cfg = ensureServerConfig(guildId);
  let count = 0;
  if (cfg.youtube.youtubeTokens?.access_token) count += 1;
  if (store.shared.youtubeTokens?.access_token) count += 1;
  for (const b of (store.shared.youtubeBackupClients || [])) {
    if (b?.tokens?.access_token) count += 1;
  }
  return Math.max(1, count);
}

function getAutoCommentDailyBudget(guildId) {
  // Automatically scales with every backup added: 7,500 write units per connected project
  // (reserving 2,500 units/project for !commands, warnings & timeouts)
  return getConnectedYoutubeProjectCount(guildId) * 7500;
}

function getYoutubeWriteCandidates(guildId) {
  const cfg = ensureServerConfig(guildId);
  const now = Date.now();
  const ready = [];
  const resting = [];

  const pushEntry = (entry, exhaustedUntil) => {
    if (!exhaustedUntil || now >= exhaustedUntil) ready.push(entry);
    else resting.push({ ...entry, exhaustedUntil });
  };

  if (cfg.youtube.youtubeTokens?.access_token) {
    pushEntry({
      label: 'Server OAuth',
      getToken: () => refreshTokenWithCreds(
        cfg.youtube.youtubeTokens,
        getEffectiveYoutubeOAuthCreds(guildId),
        (u) => { cfg.youtube.youtubeTokens = u; },
        () => { cfg.youtube.youtubeTokens = null; },
        `guild:${guildId}`
      ),
      markExhausted: () => { cfg.youtube.exhaustedUntil = Date.now() + OAUTH_QUOTA_REST_MS; schedulePersist(); broadcastState(); },
      markHealthy: () => { if (cfg.youtube.exhaustedUntil) { cfg.youtube.exhaustedUntil = 0; schedulePersist(); broadcastState(); } },
    }, Number(cfg.youtube.exhaustedUntil || 0));
  }

  if (store.shared.youtubeTokens?.access_token) {
    pushEntry({
      label: 'Primary Shared OAuth',
      getToken: () => refreshTokenWithCreds(
        store.shared.youtubeTokens,
        { clientId: store.shared.youtubeClientId, clientSecret: store.shared.youtubeClientSecret },
        (u) => { store.shared.youtubeTokens = u; },
        () => { store.shared.youtubeTokens = null; },
        'shared'
      ),
      markExhausted: () => { store.shared.youtubeExhaustedUntil = Date.now() + OAUTH_QUOTA_REST_MS; schedulePersist(); broadcastState(); },
      markHealthy: () => { if (store.shared.youtubeExhaustedUntil) { store.shared.youtubeExhaustedUntil = 0; schedulePersist(); broadcastState(); } },
    }, Number(store.shared.youtubeExhaustedUntil || 0));
  }

  for (const b of (store.shared.youtubeBackupClients || [])) {
    if (b?.tokens?.access_token) {
      pushEntry({
        label: b.label || 'Backup Project',
        getToken: () => refreshTokenWithCreds(
          b.tokens,
          { clientId: b.clientId, clientSecret: b.clientSecret },
          (u) => { b.tokens = u; },
          () => { b.tokens = null; },
          `backup:${b.id}`
        ),
        markExhausted: () => { b.exhaustedUntil = Date.now() + OAUTH_QUOTA_REST_MS; schedulePersist(); broadcastState(); },
        markHealthy: () => { if (b.exhaustedUntil) { b.exhaustedUntil = 0; schedulePersist(); broadcastState(); } },
      }, Number(b.exhaustedUntil || 0));
    }
  }

  // Always prefer Primary -> Backup 1 -> Backup 2 -> ... that are ready.
  // If all are resting, probe the oldest-rested one last so recovery is automatic the moment Google resets!
  if (ready.length > 0) return ready;
  resting.sort((a, b) => a.exhaustedUntil - b.exhaustedUntil);
  return resting.slice(0, 1);
}

async function getValidYoutubeAccessToken(guildId) {
  const candidates = getYoutubeWriteCandidates(guildId);
  for (const c of candidates) {
    const tok = await c.getToken();
    if (tok) return tok;
  }
  return null;
}

// Resolves live videoId + activeLiveChatId using 0-quota HTML -> throttled API fallback
async function resolveActiveLiveChat(guildId, forceApiFallback = false) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const apiKey = getEffectiveYoutubeApiKey(cfg);
  const accessToken = await getValidYoutubeAccessToken(guildId);

  if (!apiKey && !accessToken) {
    return { ok: false, error: 'Missing YouTube API Key (and YouTube OAuth not connected)' };
  }

  let videoId = extractYouTubeVideoId(cfg.youtube.liveVideoId);

  if (!videoId && cfg.youtube.channelId) {
    videoId = await detectLiveVideoIdZeroQuota(cfg.youtube.channelId);
    if (!videoId) {
      const now = Date.now();
      const canUseApiSearch = forceApiFallback || (now - (rt.platforms.youtube.lastApiSearchAt || 0) > 300_000);
      if (canUseApiSearch) {
        rt.platforms.youtube.lastApiSearchAt = now;
        const apiRes = await detectLiveVideoIdViaApi(cfg.youtube.channelId, apiKey, accessToken);
        if (apiRes.error) {
          console.warn(`[YouTube][${guildId}] API search fallback error:`, apiRes.error);
          return { ok: false, error: `YouTube API error: ${apiRes.error}` };
        }
        videoId = apiRes.videoId;
      }
    }
  }

  if (!videoId) {
    return { ok: false, error: `No active live stream detected for ${cfg.youtube.channelId || 'this server'}` };
  }

  const keyParam = apiKey ? `&key=${encodeURIComponent(apiKey)}` : '';
  const headers = (!apiKey && accessToken) ? { Authorization: `Bearer ${accessToken}` } : {};
  const vRes = await fetch(
    `https://www.googleapis.com/youtube/v3/videos?part=liveStreamingDetails,snippet&id=${encodeURIComponent(videoId)}${keyParam}`,
    { headers }
  );
  const vData = await vRes.json();
  if (vData.error) {
    const errMsg = vData.error.message || `HTTP ${vRes.status}`;
    if (/quota/i.test(errMsg)) markApiKeyQuotaExceeded(apiKey);
    console.warn(`[YouTube][${guildId}] videos.list error:`, errMsg);
    return { ok: false, error: `YouTube API error: ${errMsg}` };
  }

  const item = vData.items?.[0];
  const details = item?.liveStreamingDetails || {};
  const broadcastStatus = item?.snippet?.liveBroadcastContent || 'none';
  if (details.actualEndTime || broadcastStatus === 'none') {
    return { ok: false, error: 'Off Stream — auto-watching for live' };
  }
  if (broadcastStatus === 'upcoming' || !details.actualStartTime) {
    return { ok: false, error: 'Off Stream — scheduled live has not started yet' };
  }
  const chatId = details.activeLiveChatId || null;
  if (!chatId) {
    return { ok: false, error: `Video ${videoId} has no active live chat (stream may be ended or chat disabled)` };
  }

  const isNewStream = rt.platforms.youtube.liveChatId !== chatId;
  rt.platforms.youtube.liveChatId = chatId;
  rt.platforms.youtube.activeVideoId = videoId;
  if (isNewStream) {
    rt.platforms.youtube.nextPageToken = null;
    console.log(`[YouTube][${guildId}] Connected to LIVE stream ${videoId} (chatId ready)`);
    addActivity(rt, 'system', `Stream LIVE (${videoId})`, item?.snippet?.title || 'Connected to YouTube Live Chat');
  }
  rt.platforms.youtube.status = 'live';
  rt.platforms.youtube.message = `LIVE now (${videoId})`;
  return { ok: true, videoId, chatId };
}

async function sendYouTubeChatMessage(rt, text) {
  if (!rt.platforms.youtube.liveChatId) {
    const resolved = await resolveActiveLiveChat(rt.guildId, true);
    if (!resolved.ok) return { ok: false, error: resolved.error };
  }
  const candidates = getYoutubeWriteCandidates(rt.guildId);
  if (!candidates.length) {
    return { ok: false, error: 'No active YouTube Mod OAuth available (connect one or add a Backup Project)' };
  }
  let lastErr = 'YouTube send failed';
  for (const cand of candidates) {
    const token = await cand.getToken();
    if (!token) continue;
    const res = await fetch('https://www.googleapis.com/youtube/v3/liveChat/messages?part=snippet', {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        snippet: {
          liveChatId: rt.platforms.youtube.liveChatId,
          type: 'textMessageEvent',
          textMessageDetails: { messageText: String(text).slice(0, 200) },
        },
      }),
    });
    if (res.ok) {
      if (cand.markHealthy) cand.markHealthy();
      recordYoutubeWriteUnits(rt.guildId, 50);
      return { ok: true };
    }
    let detail = `HTTP ${res.status}`;
    let reason = '';
    try {
      const errJson = await res.json();
      reason = errJson.error?.errors?.[0]?.reason || '';
      const msg = errJson.error?.message;
      detail = msg ? (reason ? `${msg} (${reason})` : msg) : detail;
    } catch (_) {}
    lastErr = detail;
    if (/quota/i.test(`${reason} ${detail}`)) {
      cand.markExhausted();
      console.warn(`[YouTube][${rt.guildId}] ${cand.label} hit quota — switching to next backup client!`);
      addActivity(rt, 'system', `Switched from ${cand.label}`, 'Quota full — failing over to backup YouTube client');
      continue;
    }
    console.warn(`[YouTube][${rt.guildId}] sendChat failed (${cand.label}):`, detail);
    return { ok: false, error: detail };
  }
  return { ok: false, error: lastErr };
}

async function sendKickChatMessage(guildId, text) {
  const cfg = ensureServerConfig(guildId);
  const token = cfg.mod.kickTokens?.access_token;
  const broadcasterId = Number(cfg.mod.kickBroadcasterUserId || 0);
  if (!token) return { ok: false, error: 'Kick Mod OAuth not connected' };
  if (!broadcasterId) return { ok: false, error: 'Missing Kick Broadcaster User ID' };
  const res = await fetch('https://api.kick.com/public/v1/chat', {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ broadcaster_user_id: broadcasterId, content: String(text).slice(0, 500), type: 'user' }),
  });
  return res.ok ? { ok: true } : { ok: false, error: `Kick HTTP ${res.status}` };
}

// ============================================================================
// FAST CUSTOM !COMMANDS + FUZZY ANTI-SPAM & AUTO-TIMEOUT
// ============================================================================
function normalizeForSpam(raw) {
  return String(raw || '')
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s]/gu, ' ')
    .replace(/(.)\1{2,}/gu, '$1$1')
    .replace(/\s+/g, ' ')
    .trim();
}

function diceSimilarity(a, b) {
  if (!a || !b) return 0;
  if (a === b) return 1;
  if (a.length < 3 || b.length < 3) return a === b ? 1 : 0;
  const bigrams = (s) => {
    const m = new Map();
    for (let i = 0; i < s.length - 1; i++) {
      const g = s.slice(i, i + 2);
      m.set(g, (m.get(g) || 0) + 1);
    }
    return m;
  };
  const ba = bigrams(a);
  const bb = bigrams(b);
  let overlap = 0;
  for (const [g, cnt] of ba.entries()) {
    const other = bb.get(g) || 0;
    if (other > 0) overlap += Math.min(cnt, other);
  }
  return (2 * overlap) / ((a.length - 1) + (b.length - 1));
}

function checkFuzzySpam(rt, userKey, rawText) {
  const now = Date.now();
  const norm = normalizeForSpam(rawText);
  const stripped = norm.replace(/[0-9]+/g, '').replace(/\s+/g, ' ').trim();
  const cmp = stripped.length >= 3 ? stripped : norm;
  const prev = (rt.spamTracker.get(userKey) || []).filter((e) => now - e.ts <= 35_000);
  prev.push({ ts: now, cmp });
  rt.spamTracker.set(userKey, prev);
  if (rt.spamTracker.size > 300) {
    for (const [k, list] of rt.spamTracker.entries()) {
      if (!list.length || now - list[list.length - 1].ts > 45_000) rt.spamTracker.delete(k);
    }
  }
  // 1) Burst flood: 5+ messages in 10 seconds
  const recentBurst = prev.filter((e) => now - e.ts <= 10_000);
  if (recentBurst.length >= 5) {
    rt.spamTracker.delete(userKey);
    return 'Rapid flood spam';
  }
  // 2) Repeated / near-identical spam (even with extra characters/numbers added): 3+ similar in 35s
  if (cmp.length >= 2) {
    let similarCount = 0;
    for (const e of prev) {
      if (!e.cmp) continue;
      if (e.cmp === cmp || diceSimilarity(e.cmp, cmp) >= 0.72) similarCount += 1;
    }
    if (similarCount >= 3) {
      rt.spamTracker.delete(userKey);
      return 'Repeated spam';
    }
  }
  return null;
}

async function timeoutYouTubeUser(rt, authorChannelId, durationSeconds = 300) {
  if (!rt.platforms.youtube.liveChatId || !authorChannelId) return { ok: false, error: 'Missing liveChatId or channelId' };
  const candidates = getYoutubeWriteCandidates(rt.guildId);
  if (!candidates.length) return { ok: false, error: 'No active YouTube Mod OAuth available' };
  let lastErr = 'Timeout failed';
  for (const cand of candidates) {
    const token = await cand.getToken();
    if (!token) continue;
    const res = await fetch('https://www.googleapis.com/youtube/v3/liveChat/bans?part=snippet', {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        snippet: {
          liveChatId: rt.platforms.youtube.liveChatId,
          type: 'temporary',
          banDurationSeconds: Math.max(10, Math.min(86400, Number(durationSeconds || 300))),
          bannedUserDetails: { channelId: authorChannelId },
        },
      }),
    });
    if (res.ok) {
      if (cand.markHealthy) cand.markHealthy();
      recordYoutubeWriteUnits(rt.guildId, 50);
      return { ok: true };
    }
    let detail = `HTTP ${res.status}`;
    let reason = '';
    try {
      const errJson = await res.json();
      reason = errJson.error?.errors?.[0]?.reason || '';
      detail = errJson.error?.message || detail;
    } catch (_) {}
    lastErr = detail;
    if (/quota/i.test(`${reason} ${detail}`)) {
      cand.markExhausted();
      console.warn(`[YouTube][${rt.guildId}] ${cand.label} hit quota during timeout — switching to backup!`);
      continue;
    }
    return { ok: false, error: detail };
  }
  return { ok: false, error: lastErr };
}

async function evaluateAutoMod(guildId, platform, author, messageText, messageId, isPrivileged = false, authorChannelId = '') {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const text = String(messageText || '').trim();
  if (!text) return;

  if (cfg.mod.commands?.length) {
    const lower = text.toLowerCase();
    for (const cmd of cfg.mod.commands) {
      const trig = String(cmd.trigger || '').trim().toLowerCase();
      const reply = String(cmd.reply || '').trim();
      if (!trig || !reply) continue;
      if (lower === trig || lower.startsWith(`${trig} `)) {
        const cdKey = `${platform}:${trig}`;
        if (Date.now() - (rt.commandCooldowns.get(cdKey) || 0) < 5000) return;
        rt.commandCooldowns.set(cdKey, Date.now());
        const sendPromise = platform === 'youtube' ? sendYouTubeChatMessage(rt, reply) : sendKickChatMessage(guildId, reply);
        sendPromise.then((res) => {
          if (res.ok) addActivity(rt, 'mod', `Replied to ${trig}`, `${author} on ${platform}`);
          else addActivity(rt, 'error', `Command ${trig} failed`, res.error);
        }).catch(() => {});
        return;
      }
    }
  }

  if (!cfg.mod.enabled || isPrivileged) return;
  let violation = null;
  let shouldTimeout = false;

  if (cfg.mod.blockSpam) {
    const userKey = `${platform}:${authorChannelId || author}`;
    const spamHit = checkFuzzySpam(rt, userKey, text);
    if (spamHit) {
      violation = spamHit;
      shouldTimeout = true;
    }
  }
  if (!violation && cfg.mod.blockLinks && /(https?:\/\/|www\.|discord\.gg\/)/i.test(text)) violation = 'Link blocked';
  else if (!violation && cfg.mod.blockCaps && text.length >= 12) {
    const letters = text.replace(/[^a-zA-Z]/g, '');
    if (letters.length >= 10 && letters.replace(/[^A-Z]/g, '').length / letters.length > 0.75) violation = 'Excessive caps';
  } else if (!violation && cfg.mod.bannedWords?.length) {
    const lower = text.toLowerCase();
    const hit = cfg.mod.bannedWords.find((w) => w && lower.includes(w.toLowerCase()));
    if (hit) violation = `Banned word (${hit})`;
  }

  if (violation) {
    addActivity(rt, 'mod', `Auto-Mod: ${violation}`, `${author} (${platform})`);
    if (platform === 'youtube') {
      if (shouldTimeout && authorChannelId) {
        const strikeKey = `yt:${authorChannelId}`;
        const prevStrike = rt.spamStrikes.get(strikeKey);
        const nowTs = Date.now();
        const strikes = (prevStrike && nowTs - prevStrike.lastAt < 2 * 3600_000) ? prevStrike.count + 1 : 1;
        rt.spamStrikes.set(strikeKey, { count: strikes, lastAt: nowTs });
        if (rt.spamStrikes.size > 400) rt.spamStrikes.clear();

        if (strikes === 1) {
          // 1st offense: 10-second timeout + @mention warning
          const tRes = await timeoutYouTubeUser(rt, authorChannelId, 10);
          const cleanName = String(author || 'Viewer').replace(/^@+/, '');
          await sendYouTubeChatMessage(rt, `@${cleanName} Don't spam! (10s timeout — next time 5 min timeout)`);
          if (tRes.ok) addActivity(rt, 'mod', `Warned & timed out ${author} (10s)`, `${violation} (1st strike)`);
          else addActivity(rt, 'error', `10s timeout failed (${author})`, tRes.error);
        } else {
          // 2nd+ offense: 5-minute (300s) timeout
          const tRes = await timeoutYouTubeUser(rt, authorChannelId, 300);
          const cleanName = String(author || 'Viewer').replace(/^@+/, '');
          await sendYouTubeChatMessage(rt, `@${cleanName} Repeated spam — timed out for 5 minutes.`);
          if (tRes.ok) addActivity(rt, 'mod', `Timed out ${author} (5 min)`, `${violation} (strike #${strikes})`);
          else addActivity(rt, 'error', `5m timeout failed (${author})`, tRes.error);
        }
      } else if (messageId) {
        const token = await getValidYoutubeAccessToken(guildId);
        if (token) {
          recordYoutubeWriteUnits(guildId, 50);
          fetch(`https://www.googleapis.com/youtube/v3/liveChat/messages?id=${encodeURIComponent(messageId)}`, {
            method: 'DELETE',
            headers: { Authorization: `Bearer ${token}` },
          }).catch(() => {});
        }
      }
    }
  }
}

// ============================================================================
// AUTOMATIC YOUTUBE LIVE WATCHER (SIMULTANEOUS PER SERVER)
// ============================================================================
function stopYoutubePoller(rt) {
  if (rt.platforms.youtube.pollTimer) {
    clearTimeout(rt.platforms.youtube.pollTimer);
    rt.platforms.youtube.pollTimer = null;
  }
  rt.platforms.youtube.liveChatId = null;
  rt.platforms.youtube.activeVideoId = null;
  rt.platforms.youtube.nextPageToken = null;
  rt.platforms.youtube.itApiKey = null;
  rt.platforms.youtube.itContinuation = null;
  rt.platforms.youtube.itInitialized = false;
  rt.platforms.youtube.itFailCount = 0;
  rt.platforms.youtube.status = 'offline';
  rt.platforms.youtube.message = 'Offline';
}

// ============================================================================
// ZERO-QUOTA INNERTUBE LIVE CHAT READER (UNLIMITED 10h+ STREAMS x 4+ CHANNELS)
// ============================================================================
function extractRunsText(runsObj) {
  if (!runsObj) return '';
  if (typeof runsObj.simpleText === 'string') return runsObj.simpleText;
  if (Array.isArray(runsObj.runs)) {
    return runsObj.runs.map((r) => r.text || r.emoji?.shortcuts?.[0] || '').join('');
  }
  return '';
}

function parseAmountNumber(str) {
  const cleaned = String(str || '').replace(/[^0-9.]/g, '');
  const n = parseFloat(cleaned);
  return Number.isFinite(n) ? n : 0;
}

async function initInnerTubeLiveChat(rt, videoId) {
  try {
    const res = await fetch(`https://www.youtube.com/live_chat?is_popout=1&v=${encodeURIComponent(videoId)}`, {
      headers: YT_FETCH_HEADERS,
      redirect: 'follow',
    });
    if (!res.ok) return false;
    const html = await res.text();
    const keyM = html.match(/"INNERTUBE_API_KEY":"([^"]+)"/);
    const verM = html.match(/"INNERTUBE_CLIENT_VERSION":"([^"]+)"/);
    const contM = html.match(/"continuation":"([^"]{20,})"/);
    if (!keyM || !contM) return false;
    rt.platforms.youtube.itApiKey = keyM[1];
    rt.platforms.youtube.itClientVersion = verM ? verM[1] : '2.20261201.01.00';
    rt.platforms.youtube.itContinuation = contM[1];
    rt.platforms.youtube.itInitialized = false;
    rt.platforms.youtube.itFailCount = 0;
    console.log(`[YouTube][${rt.guildId}] Zero-Quota InnerTube live chat active for ${videoId}`);
    pushSystemLog('system', discordClient.guilds.cache.get(rt.guildId)?.name || 'YouTube', 'Zero-Quota Live Chat Connected', `Video ${videoId} (0 API units)`);
    return true;
  } catch (err) {
    console.warn(`[YouTube][${rt.guildId}] InnerTube init failed:`, err.message);
    return false;
  }
}

async function pollInnerTubeOnce(guildId, rt) {
  const yt = rt.platforms.youtube;
  if (!yt.itApiKey || !yt.itContinuation) return { ok: false };
  const res = await fetch(`https://www.youtube.com/youtubei/v1/live_chat/get_live_chat?key=${encodeURIComponent(yt.itApiKey)}`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'User-Agent': BROWSER_UA,
      Origin: 'https://www.youtube.com',
      Referer: `https://www.youtube.com/live_chat?v=${yt.activeVideoId}`,
    },
    body: JSON.stringify({
      context: { client: { clientName: 'WEB', clientVersion: yt.itClientVersion || '2.20261201.01.00', hl: 'en', gl: 'IN' } },
      continuation: yt.itContinuation,
    }),
  });
  if (!res.ok) return { ok: false };
  const data = await res.json();
  const contRoot = data?.continuationContents?.liveChatContinuation;
  if (!contRoot) return { ok: false, ended: true };

  const conts = contRoot.continuations || [];
  let nextCont = null;
  let timeoutMs = 2000;
  for (const c of conts) {
    const d = c.invalidationContinuationData || c.timedContinuationData || c.reloadContinuationData;
    if (d?.continuation) {
      nextCont = d.continuation;
      if (d.timeoutMs) timeoutMs = Number(d.timeoutMs);
      break;
    }
  }
  if (!nextCont) return { ok: false, ended: true };
  yt.itContinuation = nextCont;

  const firstPoll = !yt.itInitialized;
  yt.itInitialized = true;

  const actions = Array.isArray(contRoot.actions) ? contRoot.actions : [];
  if (!firstPoll) {
    for (const act of actions) {
      const item = act?.addChatItemAction?.item;
      if (!item) continue;
      if (item.liveChatPaidMessageRenderer) {
        const r = item.liveChatPaidMessageRenderer;
        const id = r.id || `sc_${Date.now()}_${Math.random()}`;
        if (yt.seenIds.has(id)) continue;
        yt.seenIds.add(id);
        const amountText = extractRunsText(r.purchaseAmountText);
        await triggerServerAlert(guildId, {
          platform: 'youtube',
          type: 'superchat',
          author: extractRunsText(r.authorName) || 'Viewer',
          amount: parseAmountNumber(amountText),
          currency: 'INR',
          amountText,
          message: extractRunsText(r.message),
        });
      } else if (item.liveChatPaidStickerRenderer) {
        const r = item.liveChatPaidStickerRenderer;
        const id = r.id || `st_${Date.now()}_${Math.random()}`;
        if (yt.seenIds.has(id)) continue;
        yt.seenIds.add(id);
        const amountText = extractRunsText(r.purchaseAmountText);
        await triggerServerAlert(guildId, {
          platform: 'youtube',
          type: 'superchat',
          author: extractRunsText(r.authorName) || 'Viewer',
          amount: parseAmountNumber(amountText),
          currency: 'INR',
          amountText,
          message: 'Sent a Super Sticker!',
        });
      } else if (item.liveChatMembershipItemRenderer) {
        const r = item.liveChatMembershipItemRenderer;
        const id = r.id || `mem_${Date.now()}_${Math.random()}`;
        if (yt.seenIds.has(id)) continue;
        yt.seenIds.add(id);
        await triggerServerAlert(guildId, {
          platform: 'youtube',
          type: 'membership',
          author: extractRunsText(r.authorName) || 'Member',
          amount: 0,
          amountText: 'New Member',
          message: extractRunsText(r.message) || extractRunsText(r.headerSubtext) || 'Joined Channel Membership!',
        });
      } else if (item.liveChatTextMessageRenderer) {
        const r = item.liveChatTextMessageRenderer;
        const id = r.id || `txt_${Date.now()}_${Math.random()}`;
        if (yt.seenIds.has(id)) continue;
        yt.seenIds.add(id);
        const author = extractRunsText(r.authorName) || 'Viewer';
        const text = extractRunsText(r.message);
        const badges = Array.isArray(r.authorBadges) ? r.authorBadges : [];
        const isPriv = badges.some((b) => {
          const icon = b?.liveChatAuthorBadgeRenderer?.icon?.iconType || '';
          return icon === 'OWNER' || icon === 'MODERATOR';
        });
        await evaluateAutoMod(guildId, 'youtube', author, text, id, isPriv, r.authorExternalChannelId || '');
      }
      if (yt.seenIds.size > 500) yt.seenIds.clear();
    }
  }
  return { ok: true, delay: Math.max(1500, Math.min(timeoutMs || 2000, 3500)) };
}

async function handleYoutubeStreamEnded(guildId, reasonMsg = 'Off Stream — stream ended (auto-watching)') {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const endedVid = rt.platforms.youtube.activeVideoId;
  rt.platforms.youtube.liveChatId = null;
  rt.platforms.youtube.activeVideoId = null;
  rt.platforms.youtube.nextPageToken = null;
  rt.platforms.youtube.itApiKey = null;
  rt.platforms.youtube.itContinuation = null;
  rt.platforms.youtube.itInitialized = false;
  rt.platforms.youtube.itFailCount = 0;
  rt.platforms.youtube.status = 'offline';
  rt.platforms.youtube.message = reasonMsg;
  if (endedVid && cfg.youtube.liveVideoId && extractYouTubeVideoId(cfg.youtube.liveVideoId) === endedVid) {
    cfg.youtube.liveVideoId = '';
    schedulePersist();
  }
  await endServerSession(guildId);
  broadcastState();
}

async function pollYoutubeForGuild(guildId, forceApiFallback = false) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  if (!cfg.youtube.enabled) { stopYoutubePoller(rt); broadcastState(); return; }

  try {
    if (!rt.platforms.youtube.liveChatId) {
      const resolved = await resolveActiveLiveChat(guildId, forceApiFallback);
      if (!resolved.ok) {
        const wasLive = rt.platforms.youtube.status === 'live';
        rt.platforms.youtube.status = 'offline';
        rt.platforms.youtube.message = resolved.error || 'Off Stream — auto-watching for live';
        if (wasLive || (cfg.discord.autoLeaveOnEnd && rt.connection && rt.platforms.kick.status !== 'live')) {
          await endServerSession(guildId);
        }
        broadcastState();
        rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), 20_000);
        return;
      }
      rt.platforms.youtube.lastLiveCheckAt = Date.now();
      syncAutoCommentTimer(guildId);
      broadcastState();
    }

    // Ensure VC stays connected while LIVE (retries every 15s if initial join missed)
    if (cfg.discord.autoJoinOnLive && cfg.discord.voiceChannelId && !rt.connection && Date.now() - (rt.platforms.youtube.lastVcRetryAt || 0) > 15_000) {
      rt.platforms.youtube.lastVcRetryAt = Date.now();
      connectGuildVoice(guildId, cfg.discord.voiceChannelId).catch((err) => {
        addActivity(rt, 'error', 'Auto-join VC failed', err.message);
      });
    }

    const apiKey = getEffectiveYoutubeApiKey(cfg);
    const accessToken = apiKey ? null : await getValidYoutubeAccessToken(guildId);
    const keyParam = apiKey ? `&key=${encodeURIComponent(apiKey)}` : '';
    const headers = (!apiKey && accessToken) ? { Authorization: `Bearer ${accessToken}` } : {};

    // Every 45s verify broadcast hasn't ended (catches streams that end before chat closes)
    if (rt.platforms.youtube.activeVideoId && Date.now() - (rt.platforms.youtube.lastLiveCheckAt || 0) > 300_000) {
      rt.platforms.youtube.lastLiveCheckAt = Date.now();
      try {
        const vCheckUrl = `https://www.googleapis.com/youtube/v3/videos?part=liveStreamingDetails,snippet&id=${encodeURIComponent(rt.platforms.youtube.activeVideoId)}${keyParam}`;
        const vCheckRes = await fetch(vCheckUrl, { headers });
        const vCheckData = await vCheckRes.json();
        const vItem = vCheckData.items?.[0];
        const details = vItem?.liveStreamingDetails;
        const bStatus = vItem?.snippet?.liveBroadcastContent;
        if (!details || bStatus !== 'live' || details.actualEndTime || !details.activeLiveChatId) {
          console.log(`[YouTube][${guildId}] Stream ${rt.platforms.youtube.activeVideoId} ended (actualEndTime detected)`);
          await handleYoutubeStreamEnded(guildId, 'Off Stream — stream ended (auto-watching)');
          rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), 20_000);
          return;
        }
      } catch (_) {}
    }

    // Primary: Zero-Quota InnerTube live chat reader (0 API units, runs 10h+ on 4+ channels!)
    if (!rt.platforms.youtube.itContinuation && rt.platforms.youtube.itFailCount < 3 && rt.platforms.youtube.activeVideoId) {
      const okInit = await initInnerTubeLiveChat(rt, rt.platforms.youtube.activeVideoId);
      if (!okInit) rt.platforms.youtube.itFailCount += 1;
    }
    if (rt.platforms.youtube.itContinuation) {
      const itRes = await pollInnerTubeOnce(guildId, rt);
      if (itRes.ok) {
        rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), itRes.delay || 2000);
        return;
      }
      if (itRes.ended) {
        // Confirm stream actually ended before disconnecting
        rt.platforms.youtube.lastLiveCheckAt = 0;
        rt.platforms.youtube.itContinuation = null;
      } else {
        rt.platforms.youtube.itContinuation = null;
        rt.platforms.youtube.itFailCount += 1;
      }
    }

    // Fallback: Official YouTube Data API liveChatMessages.list (quota-safe 5s+ interval)
    const pageParam = rt.platforms.youtube.nextPageToken ? `&pageToken=${encodeURIComponent(rt.platforms.youtube.nextPageToken)}` : '';
    const chatUrl = `https://www.googleapis.com/youtube/v3/liveChat/messages?liveChatId=${encodeURIComponent(rt.platforms.youtube.liveChatId)}&part=snippet,authorDetails${keyParam}${pageParam}`;
    const cRes = await fetch(chatUrl, { headers });
    const cData = await cRes.json();

    if (cData.error) {
      const msg = cData.error.message || `HTTP ${cRes.status}`;
      const reason = cData.error.errors?.[0]?.reason || '';
      if (/quota/i.test(`${reason} ${msg}`)) markApiKeyQuotaExceeded(apiKey);
      console.warn(`[YouTube][${guildId}] liveChat.messages error:`, msg, reason);
      const ended = /liveChatEnded|notFound|disabled|no longer live|ended|offline/i.test(`${reason} ${msg}`);
      if (ended) {
        await handleYoutubeStreamEnded(guildId, 'Off Stream — stream ended (auto-watching)');
      } else {
        rt.platforms.youtube.liveChatId = null;
        rt.platforms.youtube.activeVideoId = null;
        rt.platforms.youtube.status = 'offline';
        rt.platforms.youtube.message = `YouTube error: ${msg}`;
        broadcastState();
      }
      rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), 20_000);
      return;
    }

    if (cData.offlineAt) {
      console.log(`[YouTube][${guildId}] Live chat reported offlineAt: ${cData.offlineAt}`);
      await handleYoutubeStreamEnded(guildId, 'Off Stream — stream ended (auto-watching)');
      rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), 20_000);
      return;
    }

    const firstPoll = !rt.platforms.youtube.nextPageToken;
    rt.platforms.youtube.nextPageToken = cData.nextPageToken || rt.platforms.youtube.nextPageToken;

    if (!firstPoll && Array.isArray(cData.items)) {
      for (const item of cData.items) {
        if (rt.platforms.youtube.seenIds.has(item.id)) continue;
        rt.platforms.youtube.seenIds.add(item.id);
        if (rt.platforms.youtube.seenIds.size > 500) rt.platforms.youtube.seenIds.clear();
        const snip = item.snippet || {};
        const author = item.authorDetails?.displayName || 'Viewer';
        if (snip.type === 'superChatEvent' && snip.superChatDetails) {
          await triggerServerAlert(guildId, {
            platform: 'youtube',
            type: 'superchat',
            author,
            amount: Number(snip.superChatDetails.amountMicros || 0) / 1_000_000,
            currency: snip.superChatDetails.currency || 'INR',
            amountText: snip.superChatDetails.amountDisplayString || '',
            message: snip.superChatDetails.userComment || '',
          });
        } else if (snip.type === 'superStickerEvent' && snip.superStickerDetails) {
          await triggerServerAlert(guildId, {
            platform: 'youtube',
            type: 'superchat',
            author,
            amount: Number(snip.superStickerDetails.amountMicros || 0) / 1_000_000,
            currency: snip.superStickerDetails.currency || 'INR',
            amountText: snip.superStickerDetails.amountDisplayString || '',
            message: 'Sent a Super Sticker!',
          });
        } else if (snip.type === 'newSponsorEvent' || snip.type === 'memberMilestoneChatEvent') {
          await triggerServerAlert(guildId, {
            platform: 'youtube',
            type: 'membership',
            author,
            amount: 0,
            amountText: 'New Member',
            message: snip.displayMessage || 'Joined Channel Membership!',
          });
        } else if (snip.type === 'textMessageEvent') {
          const isPriv = Boolean(item.authorDetails?.isChatOwner || item.authorDetails?.isChatModerator);
          await evaluateAutoMod(guildId, 'youtube', author, snip.displayMessage, item.id, isPriv, item.authorDetails?.channelId || '');
        }
      }
    }

    const delay = Math.max(5000, Math.min(Number(cData.pollingIntervalMillis || 5500), 10000));
    rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), delay);
  } catch (err) {
    console.warn(`[YouTube][${guildId}] poll exception:`, err.message);
    rt.platforms.youtube.status = 'offline';
    rt.platforms.youtube.message = err.message;
    broadcastState();
    rt.platforms.youtube.pollTimer = setTimeout(() => pollYoutubeForGuild(guildId, false), 20_000);
  }
}

// ============================================================================
// STABLE KICK PUSHER WEBSOCKET (WITH KEEP-ALIVE PING)
// ============================================================================
function stopKickClient(rt) {
  if (rt.platforms.kick.reconnectTimer) { clearTimeout(rt.platforms.kick.reconnectTimer); rt.platforms.kick.reconnectTimer = null; }
  if (rt.platforms.kick.pingTimer) { clearInterval(rt.platforms.kick.pingTimer); rt.platforms.kick.pingTimer = null; }
  if (rt.platforms.kick.ws) { try { rt.platforms.kick.ws.close(); } catch (_) {} rt.platforms.kick.ws = null; }
  rt.platforms.kick.status = 'offline';
  rt.platforms.kick.message = 'Not connected';
}

function startKickClient(guildId) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  stopKickClient(rt);

  if (!cfg.kick.enabled || !cfg.kick.chatroomId || !WebSocketImpl) {
    rt.platforms.kick.status = 'offline';
    rt.platforms.kick.message = !cfg.kick.enabled ? 'Off' : 'Missing Chatroom ID';
    broadcastState();
    return;
  }

  const ws = new WebSocketImpl('wss://ws-us2.pusher.com/app/32cbd69e4b950bf97679?protocol=7&client=js&version=8.4.0-rc2&flash=false');
  rt.platforms.kick.ws = ws;
  rt.platforms.kick.status = 'connecting';
  rt.platforms.kick.message = 'Connecting...';
  broadcastState();

  const onOpen = () => {
    ws.send(JSON.stringify({ event: 'pusher:subscribe', data: { auth: '', channel: `chatrooms.${cfg.kick.chatroomId}.v2` } }));
    rt.platforms.kick.status = 'live';
    rt.platforms.kick.message = `Connected (${cfg.kick.channelSlug || cfg.kick.chatroomId})`;
    rt.platforms.kick.pingTimer = setInterval(() => {
      try { ws.send(JSON.stringify({ event: 'pusher:ping', data: {} })); } catch (_) {}
    }, 30_000);
    broadcastState();
  };

  const onMessage = async (raw) => {
    try {
      const payload = JSON.parse(typeof raw === 'string' ? raw : raw.data?.toString() || raw.toString());
      if (payload.event === 'App\\Events\\ChatMessageEvent') {
        const msg = JSON.parse(payload.data);
        await evaluateAutoMod(guildId, 'kick', msg.sender?.username || 'Kick Viewer', msg.content, msg.id);
      } else if (payload.event === 'App\\Events\\SubscriptionEvent' || payload.event === 'App\\Events\\GiftedSubscriptionsEvent') {
        const ev = JSON.parse(payload.data);
        await triggerServerAlert(guildId, {
          platform: 'kick',
          type: 'kick',
          author: ev.username || ev.gifter_username || 'Kick Supporter',
          amount: 0,
          amountText: 'Kick Sub',
          message: ev.gifted_usernames ? `Gifted ${ev.gifted_usernames.length} subs!` : 'Subscribed on Kick!',
        });
      }
    } catch (_) {}
  };

  const onClose = () => {
    if (rt.platforms.kick.pingTimer) { clearInterval(rt.platforms.kick.pingTimer); rt.platforms.kick.pingTimer = null; }
    if (cfg.kick.enabled) {
      rt.platforms.kick.status = 'offline';
      rt.platforms.kick.message = 'Reconnecting...';
      broadcastState();
      rt.platforms.kick.reconnectTimer = setTimeout(() => startKickClient(guildId), 12_000);
    }
  };

  if (typeof ws.on === 'function') {
    ws.on('open', onOpen); ws.on('message', onMessage); ws.on('close', onClose); ws.on('error', () => {});
  } else {
    ws.addEventListener('open', onOpen); ws.addEventListener('message', onMessage); ws.addEventListener('close', onClose);
  }
}

// ============================================================================
// AUTO-COMMENT SCHEDULER
// ============================================================================
function syncAutoCommentTimer(guildId) {
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  if (rt.autoCommentTimer) { clearInterval(rt.autoCommentTimer); rt.autoCommentTimer = null; }
  if (!cfg.mod.autoCommentEnabled || !cfg.mod.autoComments?.length) return;
  const intervalMs = Math.max(1, Number(cfg.mod.autoCommentIntervalMin || 5)) * 60_000;
  rt.autoCommentTimer = setInterval(async () => {
    const ytLive = rt.platforms.youtube.status === 'live' && Boolean(rt.platforms.youtube.liveChatId);
    const kickLive = rt.platforms.kick.status === 'live';
    if (!ytLive && !kickLive) return;
    const msgs = cfg.mod.autoComments.filter(Boolean);
    if (!msgs.length) return;
    const msg = msgs[rt.autoCommentIdx % msgs.length];
    rt.autoCommentIdx += 1;
    const ytWriteUsed = getDailyYoutubeWriteUnits(guildId);
    const ytRes = (ytLive && ytWriteUsed < getAutoCommentDailyBudget(guildId)) ? await sendYouTubeChatMessage(rt, msg) : { ok: false };
    const kickRes = kickLive ? await sendKickChatMessage(guildId, msg) : { ok: false };
    if (ytRes.ok || kickRes.ok) addActivity(rt, 'mod', 'Auto-comment posted', msg);
  }, intervalMs);
}

// ============================================================================
// DISCORD CLIENT
// ============================================================================
const discordClient = new Client({
  intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildVoiceStates, GatewayIntentBits.GuildMessages],
});

discordClient.once(Events.ClientReady, (c) => {
  console.log(`[Discord] Logged in as ${c.user.tag} across ${c.guilds.cache.size} server(s)`);
  for (const [guildId] of c.guilds.cache) {
    const cfg = ensureServerConfig(guildId);
    getRuntime(guildId);
    if (cfg.youtube.enabled || cfg.youtube.channelId || cfg.youtube.liveVideoId) {
      cfg.youtube.enabled = true;
      pollYoutubeForGuild(guildId, true);
    }
    if (cfg.kick.enabled) startKickClient(guildId);
    syncAutoCommentTimer(guildId);
  }
  broadcastState();
});

discordClient.on(Events.GuildCreate, (guild) => {
  ensureServerConfig(guild.id);
  getRuntime(guild.id);
  schedulePersist();
  broadcastState();
});

discordClient.on(Events.GuildDelete, (guild) => {
  const rt = runtimes.get(guild.id);
  if (rt) {
    stopYoutubePoller(rt);
    stopKickClient(rt);
    if (rt.autoCommentTimer) clearInterval(rt.autoCommentTimer);
    if (rt.connection) { try { rt.connection.destroy(); } catch (_) {} }
    runtimes.delete(guild.id);
  }
  broadcastState();
});

// ============================================================================
// STATE SERIALIZER
// ============================================================================
function buildState() {
  const ready = discordClient.isReady();
  const user = discordClient.user;
  const clientId = user?.id || '';
  const inviteUrl = clientId ? `https://discord.com/oauth2/authorize?client_id=${clientId}&permissions=36817920&scope=bot%20applications.commands` : '';
  const adminInviteUrl = clientId ? `https://discord.com/oauth2/authorize?client_id=${clientId}&permissions=8&scope=bot%20applications.commands` : '';

  const guilds = [];
  for (const guild of discordClient.guilds.cache.values()) {
    const cfg = ensureServerConfig(guild.id);
    const rt = getRuntime(guild.id);
    const voiceChannels = guild.channels.cache
      .filter((ch) => ch.type === ChannelType.GuildVoice || ch.type === ChannelType.GuildStageVoice)
      .sort((a, b) => a.rawPosition - b.rawPosition)
      .map((ch) => ({ id: ch.id, name: ch.name }));
    const textChannels = guild.channels.cache
      .filter((ch) => ch.type === ChannelType.GuildText || ch.type === ChannelType.GuildAnnouncement)
      .sort((a, b) => a.rawPosition - b.rawPosition)
      .map((ch) => ({ id: ch.id, name: ch.name }));

    const serverYtConnected = Boolean(cfg.youtube.youtubeTokens?.access_token);
    const anyBackupConnected = (store.shared.youtubeBackupClients || []).some((b) => Boolean(b?.tokens?.access_token));
    const effectiveYtConnected = serverYtConnected || Boolean(store.shared.youtubeTokens?.access_token) || anyBackupConnected;

    guilds.push({
      id: guild.id,
      name: guild.name,
      iconUrl: guild.iconURL({ size: 128 }) || null,
      memberCount: guild.memberCount || 0,
      platforms: {
        youtube: { status: rt.platforms.youtube.status || 'offline', message: rt.platforms.youtube.message || 'Offline' },
        kick: { status: rt.platforms.kick.status || 'offline', message: rt.platforms.kick.message || 'Not connected' },
        streamelements: { status: cfg.streamelements.enabled ? 'online' : 'offline', message: cfg.streamelements.enabled ? 'Configured' : 'Disabled' },
      },
      voice: { connected: Boolean(rt.connection), channelName: rt.voiceChannelName || null, queueLength: rt.queue.length, speaking: rt.speaking },
      session: {
        currencyTotals: rt.session.currencyTotals,
        superchatCount: rt.session.superchatCount,
        membershipCount: rt.session.membershipCount,
        kickSubCount: rt.session.kickSubCount,
      },
      activity: rt.activity,
      history: (cfg.history || []).map((h) => ({
        id: h.id, endedAt: h.endedAt, currencyTotals: h.currencyTotals || {},
        superchatCount: h.superchatCount || 0, membershipCount: h.membershipCount || 0,
        kickSubCount: h.kickSubCount || 0, alertCount: h.alertCount || 0,
      })),
      voiceChannels,
      textChannels,
      config: {
        discord: { ...cfg.discord },
        youtube: {
          enabled: Boolean(cfg.youtube.enabled),
          channelId: cfg.youtube.channelId || '',
          channelLabel: cfg.youtube.channelLabel || '',
          liveVideoId: cfg.youtube.liveVideoId || '',
          hasOwnApiKey: Boolean(cfg.youtube.apiKey),
          clientId: cfg.youtube.clientId || '',
          hasOwnClientSecret: Boolean(cfg.youtube.clientSecret),
          youtubeModConnected: effectiveYtConnected,
          hasOwnYoutubeMod: serverYtConnected,
          youtubeModChannel: (serverYtConnected ? cfg.youtube.youtubeTokens?.channelTitle : store.shared.youtubeTokens?.channelTitle) || '',
          ownYoutubeModChannel: cfg.youtube.youtubeTokens?.channelTitle || '',
        },
        kick: {
          enabled: Boolean(cfg.kick.enabled),
          channelSlug: cfg.kick.channelSlug || '',
          chatroomId: cfg.kick.chatroomId || '',
          clientId: cfg.kick.clientId || '',
          hasOwnClientSecret: Boolean(cfg.kick.clientSecret),
        },
        streamelements: { enabled: Boolean(cfg.streamelements.enabled), hasJwt: Boolean(cfg.streamelements.jwt) },
        audio: { ...cfg.audio },
        mod: {
          youtubeConnected: effectiveYtConnected,
          kickConnected: Boolean(cfg.mod.kickTokens?.access_token),
          enabled: Boolean(cfg.mod.enabled),
          blockLinks: Boolean(cfg.mod.blockLinks),
          blockCaps: Boolean(cfg.mod.blockCaps),
          blockSpam: Boolean(cfg.mod.blockSpam),
          bannedWords: cfg.mod.bannedWords || [],
          autoCommentEnabled: Boolean(cfg.mod.autoCommentEnabled),
          autoCommentIntervalMin: Number(cfg.mod.autoCommentIntervalMin || 5),
          autoComments: cfg.mod.autoComments || [],
          commands: cfg.mod.commands || [],
          kickBroadcasterUserId: cfg.mod.kickBroadcasterUserId || '',
        },
      },
    });
  }

  return {
    bot: {
      username: user?.username || 'Dhayre Alert TTS',
      tag: user?.tag || user?.username || 'Dhayre Alert TTS',
      avatarUrl: user?.displayAvatarURL({ size: 128 }) || null,
      guildCount: guilds.length,
      ping: ready ? Math.round(discordClient.ws.ping) : null,
      ready,
      inviteUrl,
      adminInviteUrl,
      persistenceMode,
    },
    shared: {
      youtubeModConnected: Boolean(store.shared.youtubeTokens?.access_token),
      youtubeModChannel: store.shared.youtubeTokens?.channelTitle || '',
      youtubeExhaustedToday: Boolean(store.shared.youtubeExhaustedUntil && Date.now() < store.shared.youtubeExhaustedUntil),
      hasYoutubeApiKey: Boolean(SHARED_YOUTUBE_API_KEY),
      youtubeClientId: store.shared.youtubeClientId || '',
      kickClientId: store.shared.kickClientId || '',
      youtubeBackupClients: (store.shared.youtubeBackupClients || []).map((b) => ({
        id: b.id,
        label: b.label || 'Backup Project',
        clientId: b.clientId || '',
        hasSecret: Boolean(b.clientSecret),
        connected: Boolean(b.tokens?.access_token),
        channelTitle: b.tokens?.channelTitle || '',
        exhaustedToday: Boolean(b.exhaustedUntil && Date.now() < b.exhaustedUntil),
      })),
    },
    guilds,
    logs: SYSTEM_LOGS,
  };
}

function broadcastState() {
  if (SSE_CLIENTS.size === 0) return;
  const payload = `event: status\ndata: ${JSON.stringify(buildState())}\n\n`;
  for (const res of SSE_CLIENTS) { try { res.write(payload); } catch (_) {} }
}

// ============================================================================
// EXPRESS SERVER & ROUTES
// ============================================================================
const app = express();
app.use(express.json({ limit: '4mb' }));

function getBaseUrl(req) {
  if (process.env.RENDER_EXTERNAL_URL) return process.env.RENDER_EXTERNAL_URL.replace(/\/+$/, '');
  return `${req.headers['x-forwarded-proto'] || req.protocol || 'https'}://${req.headers.host}`;
}

function requireAuth(req, res, next) {
  const token = (req.headers['x-auth-token'] || req.query.token || '').toString().trim();
  if (!token || !AUTH_TOKENS.has(token)) return res.status(401).json({ ok: false, error: 'Unauthorized' });
  return next();
}

app.get('/health', (_req, res) => {
  res.status(200).json({ ok: true, status: 'alive', ready: discordClient.isReady(), guilds: discordClient.guilds.cache.size, persistence: persistenceMode });
});

app.get('/', (_req, res) => res.sendFile(path.join(__dirname, 'dashboard.html')));

app.post('/api/login', (req, res) => {
  const password = String(req.body?.password || '').trim();
  if (!password || password !== DASHBOARD_PASSWORD) return res.status(401).json({ ok: false, error: 'Invalid dashboard password' });
  const token = crypto.randomBytes(24).toString('hex');
  AUTH_TOKENS.add(token);
  return res.json({ ok: true, token });
});

app.get('/api/auth/verify', requireAuth, (_req, res) => res.json({ ok: true }));

app.get('/api/status', requireAuth, async (_req, res) => {
  // If any server has YouTube enabled & offline, trigger a fresh check cleanly
  for (const [gid] of discordClient.guilds.cache) {
    const cfg = ensureServerConfig(gid);
    const rt = getRuntime(gid);
    if (cfg.youtube.enabled && !rt.platforms.youtube.liveChatId) {
      pollYoutubeForGuild(gid, false).catch(() => {});
    }
  }
  res.json({ ok: true, data: buildState() });
});

app.get('/api/events', requireAuth, (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders?.();
  res.write(`event: status\ndata: ${JSON.stringify(buildState())}\n\n`);
  SSE_CLIENTS.add(res);
  const hb = setInterval(() => { try { res.write(': ping\n\n'); } catch (_) {} }, 25_000);
  req.on('close', () => { clearInterval(hb); SSE_CLIENTS.delete(res); });
});

app.post('/api/servers/:guildId/quick-youtube', requireAuth, async (req, res) => {
  try {
    const guildId = req.params.guildId;
    const cfg = ensureServerConfig(guildId);
    const rt = getRuntime(guildId);
    const input = String(req.body?.input || '').trim();
    const resolved = await resolveYouTubeInput(input);
    cfg.youtube.enabled = true;
    cfg.youtube.channelId = resolved.channelId;
    cfg.youtube.channelLabel = resolved.channelTitle || input;
    cfg.youtube.liveVideoId = '';
    stopYoutubePoller(rt);
    await pollYoutubeForGuild(guildId, true);
    schedulePersist();
    broadcastState();
    res.json({ ok: true, resolved, data: buildState() });
  } catch (err) {
    res.status(400).json({ ok: false, error: err.message });
  }
});

app.post('/api/servers/:guildId/quick-kick', requireAuth, async (req, res) => {
  try {
    const guildId = req.params.guildId;
    const cfg = ensureServerConfig(guildId);
    const input = String(req.body?.input || '').trim();
    const resolved = await resolveKickChannel(input);
    cfg.kick.enabled = true;
    cfg.kick.channelSlug = resolved.channelSlug;
    cfg.kick.chatroomId = resolved.chatroomId;
    if (resolved.broadcasterUserId) cfg.mod.kickBroadcasterUserId = resolved.broadcasterUserId;
    startKickClient(guildId);
    schedulePersist();
    broadcastState();
    res.json({ ok: true, resolved, data: buildState() });
  } catch (err) {
    res.status(400).json({ ok: false, error: err.message });
  }
});

app.post('/api/shared/config', requireAuth, (req, res) => {
  const b = req.body || {};
  if (typeof b.youtubeClientId === 'string') store.shared.youtubeClientId = b.youtubeClientId.trim();
  if (typeof b.youtubeClientSecret === 'string' && b.youtubeClientSecret.trim()) store.shared.youtubeClientSecret = b.youtubeClientSecret.trim();
  if (typeof b.kickClientId === 'string') store.shared.kickClientId = b.kickClientId.trim();
  if (typeof b.kickClientSecret === 'string' && b.kickClientSecret.trim()) store.shared.kickClientSecret = b.kickClientSecret.trim();
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.get('/api/config/export', requireAuth, (_req, res) => {
  res.setHeader('Content-Type', 'application/json');
  res.setHeader('Content-Disposition', 'attachment; filename="dhayre-tts-servers-config.json"');
  res.send(JSON.stringify(store, null, 2));
});

app.post('/api/config/import', requireAuth, (req, res) => {
  const cfg = req.body?.config;
  if (!cfg || typeof cfg !== 'object') return res.status(400).json({ ok: false, error: 'Invalid config JSON' });
  applyLoadedSnapshot(cfg);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/discord', requireAuth, (req, res) => {
  const cfg = ensureServerConfig(req.params.guildId);
  const b = req.body || {};
  cfg.discord.voiceChannelId = String(b.voiceChannelId || '');
  cfg.discord.textChannelId = String(b.textChannelId || '');
  cfg.discord.autoJoinOnLive = Boolean(b.autoJoinOnLive);
  cfg.discord.autoLeaveOnEnd = Boolean(b.autoLeaveOnEnd);
  cfg.discord.autoPostCsv = Boolean(b.autoPostCsv);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/join', requireAuth, async (req, res) => {
  try { await connectGuildVoice(req.params.guildId, req.body?.voiceChannelId); res.json({ ok: true, data: buildState() }); }
  catch (err) { res.status(400).json({ ok: false, error: err.message }); }
});

app.post('/api/servers/:guildId/leave', requireAuth, (req, res) => { disconnectGuildVoice(req.params.guildId); res.json({ ok: true, data: buildState() }); });

app.post('/api/servers/:guildId/leave-server', requireAuth, async (req, res) => {
  try { const g = discordClient.guilds.cache.get(req.params.guildId); if (g) await g.leave(); res.json({ ok: true, data: buildState() }); }
  catch (err) { res.status(400).json({ ok: false, error: err.message }); }
});

app.post('/api/servers/:guildId/youtube', requireAuth, async (req, res) => {
  const guildId = req.params.guildId;
  const cfg = ensureServerConfig(guildId);
  const rt = getRuntime(guildId);
  const b = req.body || {};
  cfg.youtube.enabled = Boolean(b.enabled || b.liveVideoId);
  if (typeof b.channelId === 'string') cfg.youtube.channelId = b.channelId.trim();
  cfg.youtube.liveVideoId = extractYouTubeVideoId(b.liveVideoId);
  if (typeof b.apiKey === 'string' && b.apiKey.trim()) cfg.youtube.apiKey = b.apiKey.trim();
  if (typeof b.clientId === 'string') cfg.youtube.clientId = b.clientId.trim();
  if (typeof b.clientSecret === 'string' && b.clientSecret.trim()) cfg.youtube.clientSecret = b.clientSecret.trim();
  stopYoutubePoller(rt);
  if (cfg.youtube.enabled) await pollYoutubeForGuild(guildId, true);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/kick', requireAuth, (req, res) => {
  const guildId = req.params.guildId;
  const cfg = ensureServerConfig(guildId);
  const b = req.body || {};
  cfg.kick.enabled = Boolean(b.enabled);
  if (typeof b.channelSlug === 'string') cfg.kick.channelSlug = extractKickSlug(b.channelSlug);
  if (typeof b.chatroomId === 'string') cfg.kick.chatroomId = b.chatroomId.trim();
  if (typeof b.clientId === 'string') cfg.kick.clientId = b.clientId.trim();
  if (typeof b.clientSecret === 'string' && b.clientSecret.trim()) cfg.kick.clientSecret = b.clientSecret.trim();
  startKickClient(guildId);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/streamelements', requireAuth, (req, res) => {
  const cfg = ensureServerConfig(req.params.guildId);
  const b = req.body || {};
  cfg.streamelements.enabled = Boolean(b.enabled);
  if (typeof b.jwt === 'string' && b.jwt.trim()) cfg.streamelements.jwt = b.jwt.trim();
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/audio', requireAuth, (req, res) => {
  const cfg = ensureServerConfig(req.params.guildId);
  const b = req.body || {};
  cfg.audio = {
    sfxPreset: String(b.sfxPreset || 'royal_fanfare'),
    customSfxUrl: String(b.customSfxUrl || '').trim(),
    ttsLang: String(b.ttsLang || 'en-IN'),
    minSuperchatAmount: Number(b.minSuperchatAmount || 0),
    volume: Number(b.volume ?? 0.9),
    ttsSpeed: Number(b.ttsSpeed ?? 1.0),
    alertPrefix: String(b.alertPrefix || '{author} sent {amount}.'),
    ttsEnabled: Boolean(b.ttsEnabled),
    readMemberships: Boolean(b.readMemberships),
    readKickAlerts: Boolean(b.readKickAlerts),
  };
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/audio/test', requireAuth, async (req, res) => {
  const b = req.body || {};
  await triggerServerAlert(req.params.guildId, {
    platform: 'youtube',
    type: 'superchat',
    author: String(b.author || 'Dhayre Test'),
    amount: 100,
    currency: 'INR',
    amountText: String(b.amountText || '₹100'),
    message: String(b.message || 'Testing Dhayre Alert Studio multi-server TTS!'),
  });
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/audio/skip', requireAuth, (req, res) => { try { getRuntime(req.params.guildId).player.stop(true); } catch (_) {} res.json({ ok: true, data: buildState() }); });
app.post('/api/servers/:guildId/audio/clear', requireAuth, (req, res) => { const rt = getRuntime(req.params.guildId); rt.queue = []; try { rt.player.stop(true); } catch (_) {} broadcastState(); res.json({ ok: true, data: buildState() }); });

app.post('/api/servers/:guildId/mod', requireAuth, (req, res) => {
  const guildId = req.params.guildId;
  const cfg = ensureServerConfig(guildId);
  const b = req.body || {};
  cfg.mod.enabled = Boolean(b.enabled);
  cfg.mod.blockLinks = Boolean(b.blockLinks);
  cfg.mod.blockCaps = Boolean(b.blockCaps);
  cfg.mod.blockSpam = Boolean(b.blockSpam);
  cfg.mod.bannedWords = Array.isArray(b.bannedWords) ? b.bannedWords : [];
  cfg.mod.autoCommentEnabled = Boolean(b.autoCommentEnabled);
  cfg.mod.autoCommentIntervalMin = Math.max(1, Number(b.autoCommentIntervalMin || 5));
  cfg.mod.autoComments = Array.isArray(b.autoComments) ? b.autoComments : [];
  cfg.mod.commands = Array.isArray(b.commands) ? b.commands : [];
  cfg.mod.kickBroadcasterUserId = String(b.kickBroadcasterUserId || '').trim();
  syncAutoCommentTimer(guildId);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/servers/:guildId/mod/send-chat', requireAuth, async (req, res) => {
  const guildId = req.params.guildId;
  const rt = getRuntime(guildId);
  const target = String(req.body?.target || 'both');
  const message = String(req.body?.message || '').trim();
  if (!message) return res.status(400).json({ ok: false, error: 'Message is empty' });
  const errors = [];
  let sentAny = false;
  if (target === 'both' || target === 'youtube') {
    const r = await sendYouTubeChatMessage(rt, message);
    if (r.ok) sentAny = true; else errors.push(`YT: ${r.error}`);
  }
  if (target === 'both' || target === 'kick') {
    const r = await sendKickChatMessage(guildId, message);
    if (r.ok) sentAny = true; else errors.push(`Kick: ${r.error}`);
  }
  if (sentAny) { addActivity(rt, 'mod', 'Chat message sent', message); return res.json({ ok: true, data: buildState() }); }
  const errMsg = errors.join(' | ') || 'Could not send message';
  addActivity(rt, 'error', 'Chat send failed', errMsg);
  return res.status(400).json({ ok: false, error: errMsg, data: buildState() });
});

app.post('/api/servers/:guildId/session/end', requireAuth, async (req, res) => { await endServerSession(req.params.guildId); res.json({ ok: true, data: buildState() }); });

app.get('/api/servers/:guildId/session/:id/csv', requireAuth, (req, res) => {
  const cfg = ensureServerConfig(req.params.guildId);
  const rt = getRuntime(req.params.guildId);
  const alerts = req.params.id === 'current' ? rt.session.alerts : ((cfg.history || []).find((h) => h.id === req.params.id)?.alerts || []);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="earnings-${req.params.guildId}-${req.params.id}.csv"`);
  res.send(buildCsvFromAlerts(alerts));
});

app.post('/api/oauth/backup-clients', requireAuth, (req, res) => {
  const b = req.body || {};
  const clientId = String(b.clientId || '').trim();
  const clientSecret = String(b.clientSecret || '').trim();
  const label = String(b.label || '').trim() || `Backup Project ${(store.shared.youtubeBackupClients?.length || 0) + 1}`;
  if (!clientId) return res.status(400).json({ ok: false, error: 'Client ID is required' });
  if (!Array.isArray(store.shared.youtubeBackupClients)) store.shared.youtubeBackupClients = [];
  const existing = b.id ? store.shared.youtubeBackupClients.find((x) => x.id === b.id) : null;
  if (existing) {
    existing.label = label;
    existing.clientId = clientId;
    if (clientSecret) existing.clientSecret = clientSecret;
    existing.exhaustedDay = '';
  } else {
    if (!clientSecret) return res.status(400).json({ ok: false, error: 'Client Secret is required for a new backup project' });
    store.shared.youtubeBackupClients.push({
      id: `bk_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`,
      label,
      clientId,
      clientSecret,
      tokens: null,
      exhaustedDay: '',
    });
  }
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/oauth/backup-clients/delete', requireAuth, (req, res) => {
  const id = String(req.body?.id || '').trim();
  store.shared.youtubeBackupClients = (store.shared.youtubeBackupClients || []).filter((x) => x.id !== id);
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/oauth/disconnect', requireAuth, (req, res) => {
  const platform = String(req.body?.platform || 'youtube').toLowerCase();
  const scope = String(req.body?.scope || 'server').toLowerCase();
  const guildId = String(req.body?.guildId || '').trim();
  const backupId = String(req.body?.backupId || '').trim();
  if (platform === 'youtube') {
    if (scope === 'backup' && backupId) {
      const bk = (store.shared.youtubeBackupClients || []).find((x) => x.id === backupId);
      if (bk) { bk.tokens = null; bk.exhaustedUntil = 0; }
    } else if (scope === 'shared' || !guildId) {
      store.shared.youtubeTokens = null;
      store.shared.youtubeExhaustedUntil = 0;
    } else {
      const cfg = ensureServerConfig(guildId);
      cfg.youtube.youtubeTokens = null;
      cfg.youtube.exhaustedUntil = 0;
      addActivity(getRuntime(guildId), 'system', 'YouTube Mod signed out', 'Server YouTube account disconnected');
    }
  } else if (platform === 'kick' && guildId) {
    const cfg = ensureServerConfig(guildId);
    cfg.mod.kickTokens = null;
    addActivity(getRuntime(guildId), 'system', 'Kick Mod signed out', 'Server Kick account disconnected');
  }
  schedulePersist();
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

app.post('/api/logs/clear', requireAuth, (_req, res) => {
  SYSTEM_LOGS.length = 0;
  broadcastState();
  res.json({ ok: true, data: buildState() });
});

// OAuth Routes
function signOAuthState(payloadObj) {
  const data = Buffer.from(JSON.stringify({ ...payloadObj, ts: Date.now() })).toString('base64url');
  const sig = crypto.createHmac('sha256', DASHBOARD_PASSWORD || 'dhayre-oauth-key').update(data).digest('base64url');
  return `${data}.${sig}`;
}

function verifyOAuthState(token, expectedKind) {
  try {
    const [data, sig] = String(token || '').split('.');
    if (!data || !sig) return null;
    const expected = crypto.createHmac('sha256', DASHBOARD_PASSWORD || 'dhayre-oauth-key').update(data).digest('base64url');
    if (sig !== expected) return null;
    const parsed = JSON.parse(Buffer.from(data, 'base64url').toString('utf8'));
    if (parsed.kind !== expectedKind) return null;
    if (Date.now() - Number(parsed.ts || 0) > 20 * 60_000) return null;
    return parsed;
  } catch (_) { return null; }
}

app.get('/auth/youtube', requireAuth, (req, res) => {
  const guildId = String(req.query.guildId || '').trim();
  const backupId = String(req.query.backupId || '').trim();
  let creds = getEffectiveYoutubeOAuthCreds(guildId);
  if (backupId) {
    const bk = (store.shared.youtubeBackupClients || []).find((x) => x.id === backupId);
    if (!bk || !bk.clientId || !bk.clientSecret) return res.status(400).send('Backup YouTube Client not found or missing secret.');
    creds = { clientId: bk.clientId, clientSecret: bk.clientSecret };
  }
  if (!creds.clientId || !creds.clientSecret) return res.status(400).send('Save your YouTube Client ID & Secret first.');
  const state = signOAuthState({ kind: 'youtube', guildId, backupId });
  const redirectUri = `${getBaseUrl(req)}/auth/youtube/callback`;
  const ytScopes = 'https://www.googleapis.com/auth/youtube https://www.googleapis.com/auth/youtube.force-ssl';
  res.redirect(`https://accounts.google.com/o/oauth2/v2/auth?client_id=${encodeURIComponent(creds.clientId)}&redirect_uri=${encodeURIComponent(redirectUri)}&response_type=code&scope=${encodeURIComponent(ytScopes)}&access_type=offline&prompt=${encodeURIComponent('consent select_account')}&state=${encodeURIComponent(state)}`);
});

app.get('/auth/youtube/callback', async (req, res) => {
  const { code, state } = req.query;
  const st = verifyOAuthState(String(state || ''), 'youtube');
  if (!code || !st) return res.status(400).send('Invalid or expired YouTube OAuth state. Please close this tab and click Connect YouTube Mod again.');
  try {
    let creds = getEffectiveYoutubeOAuthCreds(st.guildId);
    const bkObj = st.backupId ? (store.shared.youtubeBackupClients || []).find((x) => x.id === st.backupId) : null;
    if (st.backupId) {
      if (!bkObj) return res.status(400).send('Backup YouTube Client no longer exists.');
      creds = { clientId: bkObj.clientId, clientSecret: bkObj.clientSecret };
    }
    const tRes = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST',
      body: new URLSearchParams({
        code: String(code),
        client_id: creds.clientId,
        client_secret: creds.clientSecret,
        redirect_uri: `${getBaseUrl(req)}/auth/youtube/callback`,
        grant_type: 'authorization_code',
      }),
    });
    const data = await tRes.json();
    if (!data.access_token) return res.status(400).send(`YouTube OAuth failed: ${data.error_description || data.error}`);
    const grantedScope = String(data.scope || '');
    if (!grantedScope.includes('youtube')) {
      return res.status(400).send('<h3>Permission Checkbox Not Ticked!</h3><p>Google returned a token without YouTube write permission. Go back to the dashboard, tap <b>Connect YouTube</b> again, and make sure you <b>tick the "Manage your YouTube account" checkbox</b> before tapping Continue.</p>');
    }
    let chInfo = 'No YouTube channel found on this Google profile (create a channel on youtube.com or pick your Brand Account/Mod channel!)';
    let hasChannel = false;
    let channelTitle = '';
    let channelId = '';
    try {
      const chRes = await fetch('https://www.googleapis.com/youtube/v3/channels?part=snippet&mine=true', {
        headers: { Authorization: `Bearer ${data.access_token}` },
      });
      const chData = await chRes.json();
      const ch = chData.items?.[0];
      if (ch) {
        hasChannel = true;
        channelTitle = ch.snippet?.title || 'YouTube Account';
        channelId = ch.id || '';
        chInfo = `${channelTitle} (${channelId})`;
      }
    } catch (_) {}
    const tokenObj = {
      access_token: data.access_token,
      refresh_token: data.refresh_token || '',
      expiry_date: Date.now() + Number(data.expires_in || 3600) * 1000,
      scope: grantedScope,
      channelTitle,
      channelId,
    };
    if (bkObj) {
      bkObj.tokens = { ...tokenObj, refresh_token: tokenObj.refresh_token || bkObj.tokens?.refresh_token || '' };
      bkObj.exhaustedUntil = 0;
    } else if (st.guildId) {
      const cfg = ensureServerConfig(st.guildId);
      cfg.youtube.youtubeTokens = { ...tokenObj, refresh_token: tokenObj.refresh_token || cfg.youtube.youtubeTokens?.refresh_token || '' };
      cfg.youtube.exhaustedUntil = 0;
    } else {
      store.shared.youtubeTokens = { ...tokenObj, refresh_token: tokenObj.refresh_token || store.shared.youtubeTokens?.refresh_token || '' };
      store.shared.youtubeExhaustedUntil = 0;
    }
    schedulePersist();
    broadcastState();
    console.log(`[YouTube OAuth] Connected channel: ${chInfo} | scopes: ${grantedScope}`);
    return res.send(`<h3>${hasChannel ? 'YouTube Moderator Connected!' : 'Warning: No YouTube Channel on Selected Account'}</h3><p><b>Connected Channel:</b> ${chInfo}</p><p>Close this tab and return to Dhayre Alert Studio.</p>`);
  } catch (err) {
    return res.status(500).send(`YouTube OAuth error: ${err.message}`);
  }
});

app.get('/auth/kick', requireAuth, (req, res) => {
  const guildId = String(req.query.guildId || '').trim();
  if (!guildId) return res.status(400).send('Missing guildId.');
  const creds = getEffectiveKickOAuthCreds(guildId);
  if (!creds.clientId || !creds.clientSecret) return res.status(400).send('Save your Kick Client ID & Secret first.');
  const state = crypto.randomBytes(16).toString('hex');
  const verifier = crypto.randomBytes(32).toString('base64url');
  const challenge = crypto.createHash('sha256').update(verifier).digest('base64url');
  OAUTH_STATES.set(state, { kind: 'kick', guildId, verifier, createdAt: Date.now() });
  const redirectUri = `${getBaseUrl(req)}/auth/kick/callback`;
  res.redirect(`https://id.kick.com/oauth/authorize?response_type=code&client_id=${encodeURIComponent(creds.clientId)}&redirect_uri=${encodeURIComponent(redirectUri)}&scope=${encodeURIComponent('chat:write moderation:ban channel:read')}&code_challenge=${encodeURIComponent(challenge)}&code_challenge_method=S256&state=${encodeURIComponent(state)}`);
});

app.get('/auth/kick/callback', async (req, res) => {
  const { code, state } = req.query;
  const st = OAUTH_STATES.get(String(state || ''));
  OAUTH_STATES.delete(String(state || ''));
  if (!code || !st || st.kind !== 'kick') return res.status(400).send('Invalid or expired Kick OAuth state.');
  try {
    const creds = getEffectiveKickOAuthCreds(st.guildId);
    const tRes = await fetch('https://id.kick.com/oauth/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'authorization_code',
        client_id: creds.clientId,
        client_secret: creds.clientSecret,
        redirect_uri: `${getBaseUrl(req)}/auth/kick/callback`,
        code_verifier: st.verifier,
        code: String(code),
      }),
    });
    const data = await tRes.json();
    if (!data.access_token) return res.status(400).send(`Kick OAuth failed: ${data.error_description || data.error}`);
    const cfg = ensureServerConfig(st.guildId);
    cfg.mod.kickTokens = { access_token: data.access_token, refresh_token: data.refresh_token || '', expiry_date: Date.now() + Number(data.expires_in || 3600) * 1000 };
    schedulePersist();
    broadcastState();
    return res.send('<h3>Kick Moderator Connected!</h3><p>Close this tab and return to Dhayre Alert Studio.</p>');
  } catch (err) {
    return res.status(500).send(`Kick OAuth error: ${err.message}`);
  }
});

// ============================================================================
// BOOTSTRAP
// ============================================================================
async function main() {
  await loadPersistentStore();
  http.createServer(app).listen(PORT, () => console.log(`[Server] Dhayre Alert TTS Dashboard running on port ${PORT}`));
  if (!DISCORD_TOKEN) { console.error('[Discord] Missing DISCORD_TOKEN'); return; }
  await discordClient.login(DISCORD_TOKEN);
}

main().catch((err) => { console.error('[Fatal]', err); process.exit(1); });
