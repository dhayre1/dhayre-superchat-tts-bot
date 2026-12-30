'use strict';

const express = require('express');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const http = require('http');
const https = require('https');
const { Readable } = require('stream');

const {
  Client,
  GatewayIntentBits,
  EmbedBuilder,
  AttachmentBuilder,
  ChannelType,
  PermissionsBitField,
} = require('discord.js');

const {
  joinVoiceChannel,
  createAudioPlayer,
  createAudioResource,
  AudioPlayerStatus,
  VoiceConnectionStatus,
  entersState,
  StreamType,
  getVoiceConnection,
} = require('@discordjs/voice');

let WebSocket = null;
try {
  WebSocket = require('ws');
} catch (_) {
  console.warn('[Init] ws package not installed — Kick live WebSocket disabled until ws is installed.');
}

let ioClient = null;
try {
  ioClient = require('socket.io-client');
} catch (_) {
  // Optional: only needed if StreamElements is enabled
}

// ============================================================================
// ENVIRONMENT & PERSISTENT CONFIG
// ============================================================================
const PORT = parseInt(process.env.PORT || '3000', 10);
const DISCORD_TOKEN = (process.env.DISCORD_TOKEN || '').trim();
const DISCORD_CLIENT_ID = (process.env.DISCORD_CLIENT_ID || '').trim();
const DASHBOARD_PASSWORD = (process.env.DASHBOARD_PASSWORD || 'admin123').trim();
const PUBLIC_BASE_URL = (
  process.env.RENDER_EXTERNAL_URL ||
  process.env.PUBLIC_BASE_URL ||
  'https://dhayre-superchat-tts-bot.onrender.com'
).replace(/\/+$/, '');

// Recommended permissions: ViewChannel, SendMessages, EmbedLinks, AttachFiles,
// ReadMessageHistory, Connect, Speak, UseVAD
const RECOMMENDED_PERMS = new PermissionsBitField([
  PermissionsBitField.Flags.ViewChannel,
  PermissionsBitField.Flags.SendMessages,
  PermissionsBitField.Flags.EmbedLinks,
  PermissionsBitField.Flags.AttachFiles,
  PermissionsBitField.Flags.ReadMessageHistory,
  PermissionsBitField.Flags.Connect,
  PermissionsBitField.Flags.Speak,
  PermissionsBitField.Flags.UseVAD,
]).bitfield.toString();

const ADMIN_PERMS = PermissionsBitField.Flags.Administrator.toString();

const DATA_DIR = path.join(__dirname, 'data');
const CONFIG_FILE = path.join(DATA_DIR, 'config.json');
const HISTORY_FILE = path.join(DATA_DIR, 'history.json');

function ensureDataDir() {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  } catch (err) {
    console.warn('[Storage] Could not create data dir:', err.message);
  }
}

function defaultConfig() {
  return {
    discord: {
      guildId: (process.env.DEFAULT_GUILD_ID || '').trim(),
      voiceChannelId: (process.env.DEFAULT_VOICE_CHANNEL_ID || '').trim(),
      textChannelId: (process.env.DEFAULT_TEXT_CHANNEL_ID || '').trim(),
      autoJoinOnLive: true,
      autoLeaveOnEnd: true,
      autoPostCsv: true,
    },
    youtube: {
      enabled: Boolean(process.env.YOUTUBE_CHANNEL_ID || process.env.YOUTUBE_API_KEY),
      apiKey: (process.env.YOUTUBE_API_KEY || '').trim(),
      channelId: (process.env.YOUTUBE_CHANNEL_ID || '').trim(),
      liveVideoId: '',
    },
    kick: {
      enabled: Boolean(process.env.KICK_CHATROOM_ID || process.env.KICK_CHANNEL),
      channelSlug: (process.env.KICK_CHANNEL || '').trim(),
      chatroomId: (process.env.KICK_CHATROOM_ID || '').trim(),
    },
    streamelements: {
      enabled: Boolean(process.env.STREAMELEMENTS_JWT),
      jwt: (process.env.STREAMELEMENTS_JWT || '').trim(),
    },
    audio: {
      sfxPreset: process.env.CUSTOM_SFX_URL ? 'custom' : 'royal_fanfare',
      customSfxUrl: (process.env.CUSTOM_SFX_URL || '').trim(),
      ttsEnabled: true,
      ttsLang: 'en-IN',
      ttsSpeed: 1.0,
      volume: 0.9,
      minSuperchatAmount: 0,
      readMemberships: true,
      readKickAlerts: true,
      alertPrefix: '{author} sent {amount}.',
    },
    mod: {
      enabled: false,
      youtubeClientId: (process.env.YOUTUBE_CLIENT_ID || '').trim(),
      youtubeClientSecret: (process.env.YOUTUBE_CLIENT_SECRET || '').trim(),
      youtubeRefreshToken: (process.env.YOUTUBE_REFRESH_TOKEN || '').trim(),
      kickClientId: (process.env.KICK_CLIENT_ID || '').trim(),
      kickClientSecret: (process.env.KICK_CLIENT_SECRET || '').trim(),
      kickBroadcasterUserId: (process.env.KICK_BROADCASTER_USER_ID || '').trim(),
      kickAccessToken: (process.env.KICK_ACCESS_TOKEN || '').trim(),
      blockLinks: true,
      blockCaps: false,
      capsThreshold: 80,
      blockSpam: true,
      bannedWords: [],
      timeoutSeconds: 300,
      autoCommentEnabled: false,
      autoCommentIntervalMin: 5,
      autoComments: [
        'Welcome to the stream! Drop a like and join our Discord community!',
      ],
      commands: [
        { trigger: '!discord', reply: 'Join our Discord server to squad up!' },
      ],
    },
  };
}

function deepMerge(base, override) {
  if (!override || typeof override !== 'object') return base;
  const out = Array.isArray(base) ? [...base] : { ...base };
  for (const [k, v] of Object.entries(override)) {
    if (v === undefined) continue;
    if (
      v &&
      typeof v === 'object' &&
      !Array.isArray(v) &&
      base &&
      typeof base[k] === 'object' &&
      !Array.isArray(base[k])
    ) {
      out[k] = deepMerge(base[k], v);
    } else {
      out[k] = v;
    }
  }
  return out;
}

function loadConfig() {
  ensureDataDir();
  const base = defaultConfig();
  try {
    if (fs.existsSync(CONFIG_FILE)) {
      const saved = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
      return deepMerge(base, saved);
    }
  } catch (err) {
    console.warn('[Storage] Failed to load config.json, using defaults:', err.message);
  }
  return base;
}

function saveConfig() {
  ensureDataDir();
  try {
    fs.writeFileSync(CONFIG_FILE, JSON.stringify(config, null, 2), 'utf8');
  } catch (err) {
    console.warn('[Storage] Failed to save config.json:', err.message);
  }
}

function loadHistory() {
  ensureDataDir();
  try {
    if (fs.existsSync(HISTORY_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(HISTORY_FILE, 'utf8'));
      if (Array.isArray(parsed)) return parsed;
    }
  } catch (_) {}
  return [];
}

function saveHistory() {
  ensureDataDir();
  try {
    fs.writeFileSync(HISTORY_FILE, JSON.stringify(streamHistory.slice(0, 50), null, 2), 'utf8');
  } catch (_) {}
}

let config = loadConfig();
let streamHistory = loadHistory();

// ============================================================================
// RUNTIME STATE & SSE BROADCASTER
// ============================================================================
const activityLog = [];
const sseClients = new Set();

const platformState = {
  youtube: {
    status: 'offline', // offline | connecting | live | error
    message: 'Channel is offline right now',
    videoId: null,
    liveChatId: null,
    lastCheck: null,
  },
  kick: {
    status: 'offline', // offline | connecting | connected | error
    message: 'Not connected',
    lastCheck: null,
  },
  streamelements: {
    status: 'offline',
    message: 'Disabled',
  },
};

function createEmptySession() {
  return {
    id: `stream_${Date.now()}`,
    active: false,
    startedAt: null,
    endedAt: null,
    superchatCount: 0,
    superchatTotal: 0,
    currencyTotals: {},
    jewelsCount: 0,
    membershipCount: 0,
    kickSubCount: 0,
    tipCount: 0,
    alerts: [],
  };
}

let currentSession = createEmptySession();

function logActivity(type, title, detail = '', platform = 'system') {
  const entry = {
    id: crypto.randomBytes(6).toString('hex'),
    ts: new Date().toISOString(),
    type, // alert | mod | system | error
    platform,
    title,
    detail,
  };
  activityLog.unshift(entry);
  if (activityLog.length > 60) activityLog.length = 60;
  broadcastSSE('activity', entry);
  return entry;
}

function broadcastSSE(event, payload) {
  if (sseClients.size === 0) return;
  const frame = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(frame);
    } catch (_) {
      sseClients.delete(res);
    }
  }
}

function broadcastStatus() {
  broadcastSSE('status', buildStatusPayload());
}

// ============================================================================
// AUTH TOKEN HELPERS (Survives Render Restarts)
// ============================================================================
function computeAuthToken() {
  return crypto
    .createHmac('sha256', `dhayre-tts-v2::${DASHBOARD_PASSWORD}`)
    .update('session-token-v1')
    .digest('hex');
}

function isAuthorized(req) {
  const expected = computeAuthToken();
  const headerToken = (req.headers['x-auth-token'] || '').trim();
  const queryToken = (req.query.token || '').trim();
  const provided = headerToken || queryToken;
  if (!provided || provided.length !== expected.length) return false;
  try {
    return crypto.timingSafeEqual(Buffer.from(provided), Buffer.from(expected));
  } catch (_) {
    return false;
  }
}

function requireAuth(req, res, next) {
  if (!isAuthorized(req)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized. Please sign in.' });
  }
  next();
}

// ============================================================================
// DISCORD CLIENT & VOICE ENGINE
// ============================================================================
const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildVoiceStates,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
  ],
});

const audioPlayer = createAudioPlayer();
const audioQueue = [];
let isPlayingAudio = false;
let currentVoiceChannelId = null;
let currentGuildId = null;

function getBotClientId() {
  return (client.user && client.user.id) || DISCORD_CLIENT_ID || '';
}

function buildInviteUrl(permissions = RECOMMENDED_PERMS) {
  const cid = getBotClientId();
  if (!cid) return '';
  return `https://discord.com/oauth2/authorize?client_id=${encodeURIComponent(cid)}&permissions=${encodeURIComponent(permissions)}&scope=bot%20applications.commands`;
}

function getGuildSnapshots() {
  if (!client.isReady()) return [];
  return client.guilds.cache.map((g) => {
    const voiceChannels = g.channels.cache
      .filter((c) => c.type === ChannelType.GuildVoice || c.type === ChannelType.GuildStageVoice)
      .sort((a, b) => a.position - b.position)
      .map((c) => ({ id: c.id, name: c.name }));
    const textChannels = g.channels.cache
      .filter((c) => c.type === ChannelType.GuildText || c.type === ChannelType.GuildAnnouncement)
      .sort((a, b) => a.position - b.position)
      .map((c) => ({ id: c.id, name: c.name }));
    return {
      id: g.id,
      name: g.name,
      iconUrl: g.iconURL({ size: 128 }) || null,
      memberCount: g.memberCount || 0,
      voiceChannels,
      textChannels,
    };
  });
}

async function joinSavedVoiceChannel(guildIdOverride, channelIdOverride) {
  if (!client.isReady()) throw new Error('Discord bot is not ready yet.');
  const guildId = guildIdOverride || config.discord.guildId;
  const channelId = channelIdOverride || config.discord.voiceChannelId;
  if (!guildId || !channelId) {
    throw new Error('Select a Discord Server and Voice Channel first.');
  }

  const guild = client.guilds.cache.get(guildId);
  if (!guild) {
    throw new Error('Bot is not in the selected server. Use "Add to Server" first.');
  }
  const channel = guild.channels.cache.get(channelId);
  if (!channel) {
    throw new Error('Selected voice channel not found.');
  }

  const connection = joinVoiceChannel({
    channelId: channel.id,
    guildId: guild.id,
    adapterCreator: guild.voiceAdapterCreator,
    selfDeaf: true,
    selfMute: false,
  });

  connection.subscribe(audioPlayer);
  currentGuildId = guild.id;
  currentVoiceChannelId = channel.id;

  connection.on(VoiceConnectionStatus.Disconnected, async () => {
    try {
      await Promise.race([
        entersState(connection, VoiceConnectionStatus.Signalling, 5000),
        entersState(connection, VoiceConnectionStatus.Connecting, 5000),
      ]);
    } catch (_) {
      try {
        connection.destroy();
      } catch (__) {}
      currentVoiceChannelId = null;
      broadcastStatus();
    }
  });

  try {
    await entersState(connection, VoiceConnectionStatus.Ready, 15000);
  } catch (err) {
    logActivity('error', 'Voice Connection Timeout', err.message, 'discord');
    throw new Error('Could not establish voice connection. Check Connect & Speak permissions.');
  }

  logActivity('system', 'Joined Voice Channel', `${guild.name} • #${channel.name}`, 'discord');
  broadcastStatus();
  return { guildName: guild.name, channelName: channel.name };
}

function leaveVoiceChannel() {
  const gid = currentGuildId || config.discord.guildId;
  const conn = gid ? getVoiceConnection(gid) : null;
  if (conn) {
    try {
      conn.destroy();
    } catch (_) {}
  }
  audioQueue.length = 0;
  try {
    audioPlayer.stop(true);
  } catch (_) {}
  isPlayingAudio = false;
  currentVoiceChannelId = null;
  logActivity('system', 'Left Voice Channel', 'Disconnected cleanly', 'discord');
  broadcastStatus();
}

// ============================================================================
// PURE-NODE WAV SFX SYNTHESIZER + TTS STREAMER
// ============================================================================
function synthesizeToneWav(notes, sampleRate = 24000) {
  let totalSamples = 0;
  for (const n of notes) totalSamples += Math.floor((n.durMs / 1000) * sampleRate);

  const dataSize = totalSamples * 2;
  const buf = Buffer.alloc(44 + dataSize);

  buf.write('RIFF', 0);
  buf.writeUInt32LE(36 + dataSize, 4);
  buf.write('WAVE', 8);
  buf.write('fmt ', 12);
  buf.writeUInt32LE(16, 16); // PCM
  buf.writeUInt16LE(1, 20);  // format = 1
  buf.writeUInt16LE(1, 22);  // mono
  buf.writeUInt32LE(sampleRate, 24);
  buf.writeUInt32LE(sampleRate * 2, 28);
  buf.writeUInt16LE(2, 32);
  buf.writeUInt16LE(16, 34);
  buf.write('data', 36);
  buf.writeUInt32LE(dataSize, 40);

  let offset = 44;
  for (const n of notes) {
    const count = Math.floor((n.durMs / 1000) * sampleRate);
    const amp = (n.amp || 0.35) * 32767;
    for (let i = 0; i < count; i++) {
      const t = i / sampleRate;
      const env = Math.min(1, i / (sampleRate * 0.015)) * Math.min(1, (count - i) / (sampleRate * 0.04));
      let sample = 0;
      if (n.freq > 0) {
        sample = Math.sin(2 * Math.PI * n.freq * t);
        if (n.harm) sample = 0.7 * sample + 0.3 * Math.sin(2 * Math.PI * n.freq * 2 * t);
      }
      const val = Math.max(-32768, Math.min(32767, Math.round(sample * amp * env)));
      buf.writeInt16LE(val, offset);
      offset += 2;
    }
  }
  return buf;
}

const SFX_PRESETS = {
  royal_fanfare: [
    { freq: 523.25, durMs: 140, harm: true },
    { freq: 659.25, durMs: 140, harm: true },
    { freq: 783.99, durMs: 160, harm: true },
    { freq: 1046.5, durMs: 360, harm: true },
  ],
  cash_register: [
    { freq: 1318.5, durMs: 90, harm: true },
    { freq: 0, durMs: 40 },
    { freq: 1760.0, durMs: 260, harm: true },
  ],
  arcade_coin: [
    { freq: 987.77, durMs: 90 },
    { freq: 1318.51, durMs: 280 },
  ],
  scifi_chime: [
    { freq: 440, durMs: 110, harm: true },
    { freq: 660, durMs: 110, harm: true },
    { freq: 880, durMs: 260, harm: true },
  ],
  none: [],
};

function fetchStream(url, redirects = 0) {
  return new Promise((resolve, reject) => {
    if (redirects > 4) return reject(new Error('Too many redirects'));
    const lib = url.startsWith('https') ? https : http;
    const req = lib.get(
      url,
      {
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0',
        },
        timeout: 10000,
      },
      (res) => {
        if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
          res.resume();
          const next = new URL(res.headers.location, url).toString();
          return resolve(fetchStream(next, redirects + 1));
        }
        if (res.statusCode !== 200) {
          res.resume();
          return reject(new Error(`HTTP ${res.statusCode}`));
        }
        resolve(res);
      }
    );
    req.on('error', reject);
    req.on('timeout', () => {
      req.destroy(new Error('Request timed out'));
    });
  });
}

function splitTtsChunks(text, maxLen = 175) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim();
  if (!clean) return [];
  const chunks = [];
  let remaining = clean;
  while (remaining.length > maxLen) {
    let idx = remaining.lastIndexOf(' ', maxLen);
    if (idx < 40) idx = maxLen;
    chunks.push(remaining.slice(0, idx).trim());
    remaining = remaining.slice(idx).trim();
  }
  if (remaining) chunks.push(remaining);
  return chunks.slice(0, 4);
}

function playSingleResource(resource) {
  return new Promise((resolve) => {
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      audioPlayer.removeListener(AudioPlayerStatus.Idle, done);
      audioPlayer.removeListener('error', onErr);
      resolve();
    };
    const onErr = (err) => {
      console.warn('[Audio] Playback error:', err.message);
      done();
    };
    audioPlayer.once(AudioPlayerStatus.Idle, done);
    audioPlayer.once('error', onErr);
    audioPlayer.play(resource);
  });
}

async function processAudioQueue() {
  if (isPlayingAudio) return;
  if (audioQueue.length === 0) return;

  const gid = currentGuildId || config.discord.guildId;
  let conn = gid ? getVoiceConnection(gid) : null;
  if (!conn && config.discord.guildId && config.discord.voiceChannelId) {
    try {
      await joinSavedVoiceChannel();
      conn = getVoiceConnection(config.discord.guildId);
    } catch (err) {
      logActivity('error', 'Voice Auto-Join Failed', err.message, 'discord');
      audioQueue.length = 0;
      broadcastStatus();
      return;
    }
  }
  if (!conn) {
    audioQueue.length = 0;
    broadcastStatus();
    return;
  }

  isPlayingAudio = true;
  broadcastStatus();

  while (audioQueue.length > 0) {
    const item = audioQueue.shift();
    broadcastStatus();
    try {
      // 1. Intro SFX
      const preset = config.audio.sfxPreset || 'royal_fanfare';
      if (preset === 'custom' && config.audio.customSfxUrl) {
        try {
          const sfxStream = await fetchStream(config.audio.customSfxUrl);
          const sfxRes = createAudioResource(sfxStream, { inlineVolume: true });
          if (sfxRes.volume) sfxRes.volume.setVolume(config.audio.volume || 0.9);
          await playSingleResource(sfxRes);
        } catch (err) {
          logActivity('error', 'Custom SFX Failed — Using Fallback', err.message, 'audio');
          const wav = synthesizeToneWav(SFX_PRESETS.royal_fanfare);
          const fallbackRes = createAudioResource(Readable.from(wav), {
            inputType: StreamType.Arbitrary,
            inlineVolume: true,
          });
          if (fallbackRes.volume) fallbackRes.volume.setVolume(config.audio.volume || 0.9);
          await playSingleResource(fallbackRes);
        }
      } else if (SFX_PRESETS[preset] && SFX_PRESETS[preset].length > 0) {
        const wav = synthesizeToneWav(SFX_PRESETS[preset]);
        const sfxRes = createAudioResource(Readable.from(wav), {
          inputType: StreamType.Arbitrary,
          inlineVolume: true,
        });
        if (sfxRes.volume) sfxRes.volume.setVolume(config.audio.volume || 0.9);
        await playSingleResource(sfxRes);
      }

      // 2. TTS Speech
      if (config.audio.ttsEnabled && item.ttsText) {
        const lang = encodeURIComponent(config.audio.ttsLang || 'en-IN');
        const speed = Number(config.audio.ttsSpeed || 1.0);
        const chunks = splitTtsChunks(item.ttsText);
        for (const chunk of chunks) {
          const ttsUrl = `https://translate.google.com/translate_tts?ie=UTF-8&q=${encodeURIComponent(chunk)}&tl=${lang}&ttsspeed=${speed}&client=tw-ob`;
          const ttsStream = await fetchStream(ttsUrl);
          const ttsRes = createAudioResource(ttsStream, { inlineVolume: true });
          if (ttsRes.volume) ttsRes.volume.setVolume(config.audio.volume || 0.9);
          await playSingleResource(ttsRes);
        }
      }
    } catch (err) {
      logActivity('error', 'Alert Audio Error', err.message, 'audio');
    }
  }

  isPlayingAudio = false;
  broadcastStatus();
}

// ============================================================================
// UNIFIED ALERT DISPATCHER + DISCORD EMBED + CSV EARNINGS
// ============================================================================
async function triggerAlert({
  platform = 'youtube',
  type = 'superchat', // superchat | membership | jewels | kick_sub | tip | test
  author = 'Viewer',
  amountText = '',
  amountValue = 0,
  currency = 'INR',
  message = '',
}) {
  if (type === 'superchat' && amountValue > 0 && amountValue < (config.audio.minSuperchatAmount || 0)) {
    return;
  }

  // Record in active session (except pure test alerts)
  if (type !== 'test') {
    if (!currentSession.active) {
      currentSession.active = true;
      currentSession.startedAt = new Date().toISOString();
    }
    if (type === 'superchat') {
      currentSession.superchatCount += 1;
      currentSession.superchatTotal += Number(amountValue) || 0;
      const cur = (currency || 'INR').toUpperCase();
      currentSession.currencyTotals[cur] = (currentSession.currencyTotals[cur] || 0) + (Number(amountValue) || 0);
    } else if (type === 'jewels') {
      currentSession.jewelsCount += Number(amountValue) || 1;
    } else if (type === 'membership') {
      currentSession.membershipCount += 1;
    } else if (type === 'kick_sub') {
      currentSession.kickSubCount += 1;
    } else if (type === 'tip') {
      currentSession.tipCount += 1;
    }
    currentSession.alerts.unshift({
      ts: new Date().toISOString(),
      platform,
      type,
      author,
      amountText,
      amountValue,
      currency,
      message,
    });
    if (currentSession.alerts.length > 500) currentSession.alerts.length = 500;
  }

  // Build spoken text
  const prefix = (config.audio.alertPrefix || '{author} sent {amount}.')
    .replace(/\{author\}/g, author)
    .replace(/\{amount\}/g, amountText || type);
  const ttsText = message ? `${prefix} ${message}` : prefix;

  audioQueue.push({ author, amountText, message, ttsText, platform, type });
  logActivity('alert', `${author} • ${amountText || type}`, message || '(No message)', platform);
  processAudioQueue().catch(() => {});

  // Post rich Discord embed to alert channel
  if (client.isReady() && config.discord.textChannelId) {
    try {
      const ch = await client.channels.fetch(config.discord.textChannelId).catch(() => null);
      if (ch && ch.isTextBased()) {
        const colorMap = {
          youtube: 0xef4444,
          kick: 0x22c55e,
          streamelements: 0x6366f1,
          test: 0x3b82f6,
        };
        const embed = new EmbedBuilder()
          .setColor(colorMap[platform] || 0x6366f1)
          .setTitle(`${platform.toUpperCase()} • ${type.replace('_', ' ').toUpperCase()}`)
          .addFields(
            { name: 'Supporter', value: author || 'Anonymous', inline: true },
            { name: 'Amount / Tier', value: amountText || '—', inline: true }
          )
          .setTimestamp();
        if (message) embed.setDescription(message.slice(0, 1000));
        await ch.send({ embeds: [embed] });
      }
    } catch (err) {
      console.warn('[Discord] Failed to send alert embed:', err.message);
    }
  }

  broadcastStatus();
}

function buildSessionCsv(session) {
  const esc = (v) => `"${String(v == null ? '' : v).replace(/"/g, '""')}"`;
  const rows = [
    ['Timestamp', 'Platform', 'Type', 'Author', 'Amount', 'NumericValue', 'Currency', 'Message'].join(','),
  ];
  for (const a of session.alerts || []) {
    rows.push(
      [a.ts, a.platform, a.type, a.author, a.amountText, a.amountValue, a.currency, a.message]
        .map(esc)
        .join(',')
    );
  }
  return rows.join('\n');
}

async function endAndSaveStreamSession(reason = 'Stream Ended') {
  const snapshot = {
    ...currentSession,
    active: false,
    endedAt: new Date().toISOString(),
    reason,
  };
  const hasData = snapshot.alerts.length > 0 || snapshot.startedAt;
  if (hasData) {
    streamHistory.unshift(snapshot);
    saveHistory();
  }

  // Post summary + CSV in Discord
  if (hasData && config.discord.autoPostCsv && client.isReady() && config.discord.textChannelId) {
    try {
      const ch = await client.channels.fetch(config.discord.textChannelId).catch(() => null);
      if (ch && ch.isTextBased()) {
        const csvBuf = Buffer.from(buildSessionCsv(snapshot), 'utf8');
        const fileName = `stream_earnings_${new Date().toISOString().slice(0, 10)}.csv`;
        const attachment = new AttachmentBuilder(csvBuf, { name: fileName });
        const curSummary = Object.entries(snapshot.currencyTotals || {})
          .map(([c, v]) => `${c} ${v.toFixed(2)}`)
          .join(' • ') || '0';
        const embed = new EmbedBuilder()
          .setColor(0x10b981)
          .setTitle('Stream Earnings Summary')
          .setDescription(`Session closed (${reason}). Full CSV ledger attached.`)
          .addFields(
            { name: 'Super Chats', value: `${snapshot.superchatCount} (${curSummary})`, inline: true },
            { name: 'Memberships', value: `${snapshot.membershipCount}`, inline: true },
            { name: 'Jewels / Kick Subs', value: `${snapshot.jewelsCount} / ${snapshot.kickSubCount}`, inline: true }
          )
          .setTimestamp();
        await ch.send({ embeds: [embed], files: [attachment] });
      }
    } catch (err) {
      logActivity('error', 'Failed to Post Stream CSV', err.message, 'discord');
    }
  }

  currentSession = createEmptySession();
  if (config.discord.autoLeaveOnEnd) {
    leaveVoiceChannel();
  }
  logActivity('system', 'Stream Session Saved', `${snapshot.alerts.length} alerts recorded`, 'system');
  broadcastStatus();
  return snapshot;
}

// ============================================================================
// YOUTUBE LIVE POLLER (0-Quota /live Check + Search API Fallback)
// ============================================================================
let ytCheckTimer = null;
let ytChatTimer = null;
let ytNextPageToken = null;
let ytLastSearchFallback = 0;
const seenYtMsgIds = new Set();

async function detectLiveVideoIdZeroQuota(channelId) {
  try {
    const res = await fetch(`https://www.youtube.com/channel/${encodeURIComponent(channelId)}/live`, {
      headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0' },
    });
    if (!res.ok) return null;
    const html = await res.text();
    if (!html.includes('"isLive":true') && !html.includes('"isLiveNow":true')) return null;
    const m = html.match(/<link rel="canonical" href="https:\/\/www\.youtube\.com\/watch\?v=([a-zA-Z0-9_-]{11})"/);
    return m ? m[1] : null;
  } catch (_) {
    return null;
  }
}

async function detectLiveVideoIdApiFallback(channelId, apiKey) {
  if (!apiKey) return null;
  const now = Date.now();
  if (now - ytLastSearchFallback < 10 * 60 * 1000) return null; // max once every 10m
  ytLastSearchFallback = now;
  try {
    const url = `https://www.googleapis.com/youtube/v3/search?part=id&channelId=${encodeURIComponent(channelId)}&eventType=live&type=video&key=${encodeURIComponent(apiKey)}`;
    const res = await fetch(url);
    const data = await res.json();
    return data.items && data.items[0] && data.items[0].id ? data.items[0].id.videoId : null;
  } catch (_) {
    return null;
  }
}

async function fetchActiveLiveChatId(videoId, apiKey) {
  const url = `https://www.googleapis.com/youtube/v3/videos?part=liveStreamingDetails&id=${encodeURIComponent(videoId)}&key=${encodeURIComponent(apiKey)}`;
  const res = await fetch(url);
  const data = await res.json();
  const item = data.items && data.items[0];
  return item && item.liveStreamingDetails ? item.liveStreamingDetails.activeLiveChatId || null : null;
}

async function pollYouTubeChat() {
  if (!config.youtube.enabled || !platformState.youtube.liveChatId || !config.youtube.apiKey) return;
  try {
    let url = `https://www.googleapis.com/youtube/v3/liveChat/messages?liveChatId=${encodeURIComponent(platformState.youtube.liveChatId)}&part=snippet,authorDetails&key=${encodeURIComponent(config.youtube.apiKey)}`;
    if (ytNextPageToken) url += `&pageToken=${encodeURIComponent(ytNextPageToken)}`;
    const res = await fetch(url);
    const data = await res.json();

    if (data.error) {
      const reason = data.error.errors && data.error.errors[0] ? data.error.errors[0].reason : '';
      if (reason === 'liveChatEnded' || reason === 'liveChatNotFound') {
        platformState.youtube.status = 'offline';
        platformState.youtube.message = 'Livestream ended';
        platformState.youtube.liveChatId = null;
        platformState.youtube.videoId = null;
        ytNextPageToken = null;
        await endAndSaveStreamSession('YouTube Stream Ended');
        return;
      }
      platformState.youtube.status = 'error';
      platformState.youtube.message = data.error.message || 'YouTube API error';
      broadcastStatus();
      ytChatTimer = setTimeout(pollYouTubeChat, 15000);
      return;
    }

    ytNextPageToken = data.nextPageToken || ytNextPageToken;
    for (const item of data.items || []) {
      if (seenYtMsgIds.has(item.id)) continue;
      seenYtMsgIds.add(item.id);
      if (seenYtMsgIds.size > 2000) seenYtMsgIds.clear();

      const sn = item.snippet || {};
      const ad = item.authorDetails || {};
      const author = ad.displayName || 'Viewer';

      if (sn.type === 'superChatEvent' && sn.superChatDetails) {
        const d = sn.superChatDetails;
        await triggerAlert({
          platform: 'youtube',
          type: 'superchat',
          author,
          amountText: d.amountDisplayString || '',
          amountValue: Number(d.amountMicros || 0) / 1e6,
          currency: d.currency || 'INR',
          message: d.userComment || '',
        });
      } else if (sn.type === 'superStickerEvent' && sn.superStickerDetails) {
        const d = sn.superStickerDetails;
        await triggerAlert({
          platform: 'youtube',
          type: 'superchat',
          author,
          amountText: d.amountDisplayString || 'Super Sticker',
          amountValue: Number(d.amountMicros || 0) / 1e6,
          currency: d.currency || 'INR',
          message: 'Sent a Super Sticker!',
        });
      } else if (
        config.audio.readMemberships &&
        (sn.type === 'newSponsorEvent' || sn.type === 'memberMilestoneChatEvent' || sn.type === 'membershipGiftingEvent')
      ) {
        await triggerAlert({
          platform: 'youtube',
          type: 'membership',
          author,
          amountText: 'Channel Member',
          amountValue: 1,
          currency: 'MEM',
          message: sn.displayMessage || 'Welcome to the channel membership!',
        });
      } else if (sn.type === 'textMessageEvent') {
        handleModerationAndCommands('youtube', {
          messageId: item.id,
          author,
          authorChannelId: ad.channelId,
          isMod: Boolean(ad.isChatModerator || ad.isChatOwner),
          text: sn.displayMessage || '',
        }).catch(() => {});
      }
    }

    const waitMs = Math.max(4000, Number(data.pollingIntervalMillis || 5000));
    ytChatTimer = setTimeout(pollYouTubeChat, waitMs);
  } catch (err) {
    platformState.youtube.status = 'error';
    platformState.youtube.message = err.message;
    broadcastStatus();
    ytChatTimer = setTimeout(pollYouTubeChat, 15000);
  }
}

async function checkYouTubeLiveStatus() {
  if (!config.youtube.enabled) {
    platformState.youtube.status = 'offline';
    platformState.youtube.message = 'Disabled';
    broadcastStatus();
    return;
  }
  if (!config.youtube.apiKey) {
    platformState.youtube.status = 'error';
    platformState.youtube.message = 'Missing YouTube API Key';
    broadcastStatus();
    return;
  }
  if (platformState.youtube.liveChatId) return; // already live

  platformState.youtube.lastCheck = new Date().toISOString();
  let videoId = (config.youtube.liveVideoId || '').trim();
  if (!videoId && config.youtube.channelId) {
    videoId = await detectLiveVideoIdZeroQuota(config.youtube.channelId);
    if (!videoId) {
      videoId = await detectLiveVideoIdApiFallback(config.youtube.channelId, config.youtube.apiKey);
    }
  }

  if (!videoId) {
    platformState.youtube.status = 'offline';
    platformState.youtube.message = 'Channel is offline right now';
    broadcastStatus();
    return;
  }

  const liveChatId = await fetchActiveLiveChatId(videoId, config.youtube.apiKey).catch(() => null);
  if (!liveChatId) {
    platformState.youtube.status = 'offline';
    platformState.youtube.message = 'Channel is offline right now';
    broadcastStatus();
    return;
  }

  platformState.youtube.status = 'live';
  platformState.youtube.videoId = videoId;
  platformState.youtube.liveChatId = liveChatId;
  platformState.youtube.message = `Live connected (${videoId})`;
  ytNextPageToken = null;
  logActivity('system', 'YouTube Live Detected', `Video ${videoId}`, 'youtube');

  if (config.discord.autoJoinOnLive && config.discord.guildId && config.discord.voiceChannelId) {
    joinSavedVoiceChannel().catch((err) => {
      logActivity('error', 'Auto-Join VC Failed', err.message, 'discord');
    });
  }

  broadcastStatus();
  if (ytChatTimer) clearTimeout(ytChatTimer);
  pollYouTubeChat();
}

function startYouTubeMonitor() {
  if (ytCheckTimer) clearInterval(ytCheckTimer);
  if (ytChatTimer) clearTimeout(ytChatTimer);
  platformState.youtube.liveChatId = null;
  checkYouTubeLiveStatus().catch(() => {});
  ytCheckTimer = setInterval(() => {
    checkYouTubeLiveStatus().catch(() => {});
  }, 60 * 1000);
}

// ============================================================================
// KICK PUSHER WEBSOCKET CONNECTOR
// ============================================================================
let kickWs = null;
let kickReconnectTimer = null;

function connectKick() {
  if (kickReconnectTimer) clearTimeout(kickReconnectTimer);
  if (kickWs) {
    try {
      kickWs.terminate();
    } catch (_) {}
    kickWs = null;
  }

  if (!config.kick.enabled || !config.kick.chatroomId) {
    platformState.kick.status = 'offline';
    platformState.kick.message = config.kick.enabled ? 'Missing Kick Chatroom ID' : 'Disabled';
    broadcastStatus();
    return;
  }
  if (!WebSocket) {
    platformState.kick.status = 'error';
    platformState.kick.message = 'ws package missing';
    broadcastStatus();
    return;
  }

  platformState.kick.status = 'connecting';
  platformState.kick.message = `Connecting to chatroom #${config.kick.chatroomId}...`;
  broadcastStatus();

  const pusherUrl =
    'wss://ws-us2.pusher.com/app/32cbd69e4b950bf97679?protocol=7&client=js&version=8.4.0-rc2&flash=false';
  const ws = new WebSocket(pusherUrl);
  kickWs = ws;

  ws.on('open', () => {
    ws.send(
      JSON.stringify({
        event: 'pusher:subscribe',
        data: { auth: '', channel: `chatrooms.${config.kick.chatroomId}.v2` },
      })
    );
    platformState.kick.status = 'connected';
    platformState.kick.message = `Connected to chatroom #${config.kick.chatroomId}`;
    platformState.kick.lastCheck = new Date().toISOString();
    logActivity('system', 'Kick Connected', `Chatroom #${config.kick.chatroomId}`, 'kick');
    broadcastStatus();
  });

  ws.on('message', (raw) => {
    try {
      const pkt = JSON.parse(raw.toString());
      if (!pkt.event || pkt.event.startsWith('pusher:')) return;
      const data = typeof pkt.data === 'string' ? JSON.parse(pkt.data) : pkt.data || {};

      if (
        config.audio.readKickAlerts &&
        (pkt.event.includes('SubscriptionEvent') || pkt.event.includes('GiftedSubscriptionsEvent'))
      ) {
        const author = data.username || data.gifter_username || 'Kick Supporter';
        const count = Array.isArray(data.gifted_usernames) ? data.gifted_usernames.length : 1;
        triggerAlert({
          platform: 'kick',
          type: 'kick_sub',
          author,
          amountText: count > 1 ? `${count} Gifted Subs` : 'Kick Subscription',
          amountValue: count,
          currency: 'SUB',
          message: data.message || '',
        }).catch(() => {});
      } else if (pkt.event.includes('ChatMessageEvent')) {
        const sender = data.sender || {};
        const badges = (sender.identity && sender.identity.badges) || [];
        const isMod = badges.some((b) => b.type === 'moderator' || b.type === 'broadcaster');
        handleModerationAndCommands('kick', {
          messageId: data.id,
          author: sender.username || 'Viewer',
          isMod,
          text: data.content || '',
        }).catch(() => {});
      }
    } catch (_) {}
  });

  ws.on('close', () => {
    if (!config.kick.enabled) return;
    platformState.kick.status = 'connecting';
    platformState.kick.message = 'Reconnecting in 10s...';
    broadcastStatus();
    kickReconnectTimer = setTimeout(connectKick, 10000);
  });

  ws.on('error', (err) => {
    platformState.kick.status = 'error';
    platformState.kick.message = err.message;
    broadcastStatus();
  });
}

// ============================================================================
// STREAMELEMENTS CONNECTOR (OPTIONAL)
// ============================================================================
let seSocket = null;

function connectStreamElements() {
  if (seSocket) {
    try {
      seSocket.disconnect();
    } catch (_) {}
    seSocket = null;
  }
  if (!config.streamelements.enabled || !config.streamelements.jwt) {
    platformState.streamelements.status = 'offline';
    platformState.streamelements.message = 'Disabled';
    broadcastStatus();
    return;
  }
  if (!ioClient) {
    platformState.streamelements.status = 'error';
    platformState.streamelements.message = 'socket.io-client not installed';
    broadcastStatus();
    return;
  }

  platformState.streamelements.status = 'connecting';
  platformState.streamelements.message = 'Authenticating...';
  broadcastStatus();

  seSocket = ioClient('https://realtime.streamelements.com', { transports: ['websocket'] });
  seSocket.on('connect', () => {
    seSocket.emit('authenticate', { method: 'jwt', token: config.streamelements.jwt });
  });
  seSocket.on('authenticated', () => {
    platformState.streamelements.status = 'connected';
    platformState.streamelements.message = 'Authenticated';
    logActivity('system', 'StreamElements Connected', 'Listening for tips & alerts', 'streamelements');
    broadcastStatus();
  });
  seSocket.on('event', (ev) => {
    if (!ev || !ev.data) return;
    if (ev.type === 'tip' || ev.type === 'superchat') {
      triggerAlert({
        platform: 'streamelements',
        type: ev.type === 'tip' ? 'tip' : 'superchat',
        author: ev.data.username || 'Supporter',
        amountText: `${ev.data.currency || ''} ${ev.data.amount || ''}`.trim(),
        amountValue: Number(ev.data.amount || 0),
        currency: ev.data.currency || 'USD',
        message: ev.data.message || '',
      }).catch(() => {});
    }
  });
  seSocket.on('disconnect', () => {
    platformState.streamelements.status = 'offline';
    platformState.streamelements.message = 'Disconnected';
    broadcastStatus();
  });
}

// ============================================================================
// AUTO-MODERATION, !COMMANDS & TIMED AUTO-COMMENT
// ============================================================================
const spamTracker = new Map();
let autoCommentTimer = null;
let autoCommentIdx = 0;

async function getYouTubeAccessToken() {
  if (!config.mod.youtubeClientId || !config.mod.youtubeClientSecret || !config.mod.youtubeRefreshToken) {
    return null;
  }
  const body = new URLSearchParams({
    client_id: config.mod.youtubeClientId,
    client_secret: config.mod.youtubeClientSecret,
    refresh_token: config.mod.youtubeRefreshToken,
    grant_type: 'refresh_token',
  });
  const res = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body,
  });
  const data = await res.json();
  return data.access_token || null;
}

async function sendYouTubeChatMessage(text) {
  if (!platformState.youtube.liveChatId) throw new Error('YouTube is not live right now.');
  const token = await getYouTubeAccessToken();
  if (!token) throw new Error('YouTube Mod OAuth is not connected.');
  const res = await fetch('https://www.googleapis.com/youtube/v3/liveChat/messages?part=snippet', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      snippet: {
        liveChatId: platformState.youtube.liveChatId,
        type: 'textMessageEvent',
        textMessageDetails: { messageText: text.slice(0, 200) },
      },
    }),
  });
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`YouTube send failed (${res.status}): ${errText.slice(0, 120)}`);
  }
}

async function sendKickChatMessage(text) {
  if (!config.mod.kickAccessToken || !config.mod.kickBroadcasterUserId) {
    throw new Error('Kick Mod OAuth is not connected.');
  }
  const res = await fetch('https://api.kick.com/public/v1/chat', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${config.mod.kickAccessToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      broadcaster_user_id: Number(config.mod.kickBroadcasterUserId),
      content: text.slice(0, 500),
      type: 'user',
    }),
  });
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`Kick send failed (${res.status}): ${errText.slice(0, 120)}`);
  }
}

async function handleModerationAndCommands(platform, msg) {
  const text = (msg.text || '').trim();
  if (!text) return;

  // 1. Custom !commands
  const lower = text.toLowerCase();
  for (const cmd of config.mod.commands || []) {
    if (cmd.trigger && lower === cmd.trigger.toLowerCase().trim()) {
      try {
        if (platform === 'youtube') await sendYouTubeChatMessage(cmd.reply);
        if (platform === 'kick') await sendKickChatMessage(cmd.reply);
        logActivity('mod', `Replied to ${cmd.trigger}`, `Sent on ${platform}`, platform);
      } catch (_) {}
      return;
    }
  }

  // 2. Auto-Moderation (skip mods/owners)
  if (!config.mod.enabled || msg.isMod) return;
  let violation = null;

  if (config.mod.blockLinks && /(https?:\/\/|www\.|\.[a-z]{2,4}\/)/i.test(text)) {
    violation = 'Unauthorized link';
  }
  if (!violation && Array.isArray(config.mod.bannedWords) && config.mod.bannedWords.length > 0) {
    const hit = config.mod.bannedWords.find((w) => w && lower.includes(w.toLowerCase().trim()));
    if (hit) violation = `Banned word (${hit})`;
  }
  if (!violation && config.mod.blockCaps && text.length >= 12) {
    const letters = text.replace(/[^a-zA-Z]/g, '');
    if (letters.length >= 10) {
      const upper = letters.replace(/[^A-Z]/g, '').length;
      if ((upper / letters.length) * 100 >= (config.mod.capsThreshold || 80)) {
        violation = 'Excessive CAPS';
      }
    }
  }
  if (!violation && config.mod.blockSpam) {
    const key = `${platform}:${msg.author}`;
    const now = Date.now();
    const recent = (spamTracker.get(key) || []).filter((t) => now - t < 8000);
    recent.push(now);
    spamTracker.set(key, recent);
    if (recent.length >= 4) violation = 'Rapid spam';
  }

  if (violation) {
    logActivity('mod', `Flagged ${msg.author}`, `${violation} — "${text.slice(0, 60)}"`, platform);
    if (platform === 'youtube' && msg.messageId) {
      try {
        const token = await getYouTubeAccessToken();
        if (token) {
          await fetch(
            `https://www.googleapis.com/youtube/v3/liveChat/messages?id=${encodeURIComponent(msg.messageId)}`,
            { method: 'DELETE', headers: { Authorization: `Bearer ${token}` } }
          );
        }
      } catch (_) {}
    }
  }
}

function restartAutoCommentTimer() {
  if (autoCommentTimer) clearInterval(autoCommentTimer);
  if (!config.mod.autoCommentEnabled || !config.mod.autoComments || config.mod.autoComments.length === 0) {
    return;
  }
  const intervalMs = Math.max(1, Number(config.mod.autoCommentIntervalMin || 5)) * 60 * 1000;
  autoCommentTimer = setInterval(async () => {
    const list = config.mod.autoComments.filter(Boolean);
    if (list.length === 0) return;
    const text = list[autoCommentIdx % list.length];
    autoCommentIdx += 1;
    if (platformState.youtube.status === 'live' && config.mod.youtubeRefreshToken) {
      sendYouTubeChatMessage(text).catch(() => {});
    }
    if (platformState.kick.status === 'connected' && config.mod.kickAccessToken) {
      sendKickChatMessage(text).catch(() => {});
    }
  }, intervalMs);
}

// ============================================================================
// DISCORD COMMANDS (!join / !leave)
// ============================================================================
client.on('ready', () => {
  console.log(`[Discord] Logged in as ${client.user.tag} across ${client.guilds.cache.size} server(s)`);
  logActivity('system', 'Discord Bot Online', `${client.user.tag} (${client.guilds.cache.size} servers)`, 'discord');
  broadcastStatus();
});

client.on('guildCreate', (guild) => {
  logActivity('system', 'Added to New Server', `${guild.name} (${guild.memberCount} members)`, 'discord');
  broadcastStatus();
});

client.on('guildDelete', (guild) => {
  logActivity('system', 'Removed from Server', guild.name || guild.id, 'discord');
  broadcastStatus();
});

client.on('messageCreate', async (msg) => {
  if (msg.author.bot || !msg.guild) return;
  const content = msg.content.trim().toLowerCase();
  if (content === '!join') {
    const vc = msg.member && msg.member.voice && msg.member.voice.channel;
    const targetGuild = msg.guild.id;
    const targetVc = vc ? vc.id : config.discord.voiceChannelId;
    try {
      const info = await joinSavedVoiceChannel(targetGuild, targetVc);
      await msg.reply(`Joined **${info.channelName}** and ready for Super Chat alerts.`);
    } catch (err) {
      await msg.reply(`Could not join VC: ${err.message}`);
    }
  } else if (content === '!leave') {
    leaveVoiceChannel();
    await msg.reply('Left the voice channel.');
  }
});

// ============================================================================
// STATUS PAYLOAD BUILDER
// ============================================================================
function buildStatusPayload() {
  const guilds = getGuildSnapshots();
  const activeGuild = guilds.find((g) => g.id === (currentGuildId || config.discord.guildId));
  const activeVc = activeGuild
    ? activeGuild.voiceChannels.find((v) => v.id === (currentVoiceChannelId || config.discord.voiceChannelId))
    : null;

  return {
    serverTime: new Date().toISOString(),
    bot: {
      ready: client.isReady(),
      id: getBotClientId(),
      tag: client.user ? client.user.tag : 'Connecting...',
      username: client.user ? client.user.username : 'Dhayre Alert TTS',
      avatarUrl: client.user ? client.user.displayAvatarURL({ size: 128 }) : null,
      ping: client.isReady() ? Math.round(client.ws.ping) : null,
      uptimeSec: Math.floor(process.uptime()),
      guildCount: guilds.length,
      inviteUrl: buildInviteUrl(RECOMMENDED_PERMS),
      adminInviteUrl: buildInviteUrl(ADMIN_PERMS),
    },
    guilds,
    voice: {
      connected: Boolean(currentVoiceChannelId),
      guildId: currentGuildId || config.discord.guildId || '',
      guildName: activeGuild ? activeGuild.name : '',
      channelId: currentVoiceChannelId || config.discord.voiceChannelId || '',
      channelName: activeVc ? activeVc.name : '',
      speaking: isPlayingAudio,
      queueLength: audioQueue.length,
    },
    platforms: platformState,
    config: {
      discord: config.discord,
      youtube: {
        enabled: config.youtube.enabled,
        channelId: config.youtube.channelId,
        liveVideoId: config.youtube.liveVideoId,
        hasApiKey: Boolean(config.youtube.apiKey),
      },
      kick: config.kick,
      streamelements: {
        enabled: config.streamelements.enabled,
        hasJwt: Boolean(config.streamelements.jwt),
      },
      audio: config.audio,
      mod: {
        enabled: config.mod.enabled,
        youtubeConnected: Boolean(config.mod.youtubeRefreshToken),
        kickConnected: Boolean(config.mod.kickAccessToken),
        hasYoutubeOauth: Boolean(config.mod.youtubeClientId && config.mod.youtubeClientSecret),
        hasKickOauth: Boolean(config.mod.kickClientId && config.mod.kickClientSecret),
        kickBroadcasterUserId: config.mod.kickBroadcasterUserId,
        blockLinks: config.mod.blockLinks,
        blockCaps: config.mod.blockCaps,
        capsThreshold: config.mod.capsThreshold,
        blockSpam: config.mod.blockSpam,
        bannedWords: config.mod.bannedWords,
        timeoutSeconds: config.mod.timeoutSeconds,
        autoCommentEnabled: config.mod.autoCommentEnabled,
        autoCommentIntervalMin: config.mod.autoCommentIntervalMin,
        autoComments: config.mod.autoComments,
        commands: config.mod.commands,
      },
    },
    session: {
      id: currentSession.id,
      active: currentSession.active,
      startedAt: currentSession.startedAt,
      superchatCount: currentSession.superchatCount,
      superchatTotal: currentSession.superchatTotal,
      currencyTotals: currentSession.currencyTotals,
      jewelsCount: currentSession.jewelsCount,
      membershipCount: currentSession.membershipCount,
      kickSubCount: currentSession.kickSubCount,
      tipCount: currentSession.tipCount,
      recentAlerts: currentSession.alerts.slice(0, 20),
    },
    history: streamHistory.slice(0, 20).map((s) => ({
      id: s.id,
      startedAt: s.startedAt,
      endedAt: s.endedAt,
      reason: s.reason,
      superchatCount: s.superchatCount,
      currencyTotals: s.currencyTotals,
      membershipCount: s.membershipCount,
      kickSubCount: s.kickSubCount,
      alertCount: (s.alerts || []).length,
    })),
    activity: activityLog.slice(0, 35),
    oauthRedirects: {
      youtube: `${PUBLIC_BASE_URL}/auth/youtube/callback`,
      kick: `${PUBLIC_BASE_URL}/auth/kick/callback`,
    },
  };
}

// ============================================================================
// EXPRESS SERVER & API ROUTES
// ============================================================================
const app = express();
app.use(express.json({ limit: '1mb' }));

// Health check (unauthenticated, for Render / cron-job.org)
app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    status: 'alive',
    botReady: client.isReady(),
    guilds: client.isReady() ? client.guilds.cache.size : 0,
    uptimeSec: Math.floor(process.uptime()),
  });
});

// Serve dashboard.html
function serveDashboard(_req, res) {
  const candidates = [
    path.join(__dirname, 'dashboard.html'),
    path.join(__dirname, 'public', 'dashboard.html'),
  ];
  const filePath = candidates.find((p) => fs.existsSync(p));
  if (!filePath) {
    return res.status(404).send('dashboard.html not found in project root.');
  }
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(filePath);
}

app.get('/', serveDashboard);
app.get('/dashboard', serveDashboard);

// Auth endpoints
app.post('/api/login', (req, res) => {
  const pw = String((req.body && req.body.password) || '').trim();
  if (pw !== DASHBOARD_PASSWORD) {
    return res.status(401).json({ ok: false, error: 'Incorrect dashboard password.' });
  }
  res.json({ ok: true, token: computeAuthToken() });
});

app.get('/api/auth/verify', requireAuth, (_req, res) => {
  res.json({ ok: true });
});

// Real-time SSE stream
app.get('/api/events', requireAuth, (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders && res.flushHeaders();

  sseClients.add(res);
  res.write(`event: status\ndata: ${JSON.stringify(buildStatusPayload())}\n\n`);

  const keepAlive = setInterval(() => {
    try {
      res.write(`: ping\n\n`);
    } catch (_) {
      clearInterval(keepAlive);
      sseClients.delete(res);
    }
  }, 25000);

  req.on('close', () => {
    clearInterval(keepAlive);
    sseClients.delete(res);
  });
});

// Full status & invite info
app.get('/api/status', requireAuth, (_req, res) => {
  res.json({ ok: true, data: buildStatusPayload() });
});

app.get('/api/invite', requireAuth, (_req, res) => {
  const inviteUrl = buildInviteUrl(RECOMMENDED_PERMS);
  const adminInviteUrl = buildInviteUrl(ADMIN_PERMS);
  if (!inviteUrl) {
    return res.status(503).json({
      ok: false,
      error: 'Bot is still connecting to Discord. Wait a few seconds and try again.',
    });
  }
  res.json({
    ok: true,
    clientId: getBotClientId(),
    inviteUrl,
    adminInviteUrl,
    guildCount: client.isReady() ? client.guilds.cache.size : 0,
  });
});

// Discord controls
app.post('/api/discord/config', requireAuth, (req, res) => {
  const b = req.body || {};
  config.discord = {
    ...config.discord,
    guildId: b.guildId !== undefined ? String(b.guildId).trim() : config.discord.guildId,
    voiceChannelId: b.voiceChannelId !== undefined ? String(b.voiceChannelId).trim() : config.discord.voiceChannelId,
    textChannelId: b.textChannelId !== undefined ? String(b.textChannelId).trim() : config.discord.textChannelId,
    autoJoinOnLive: b.autoJoinOnLive !== undefined ? Boolean(b.autoJoinOnLive) : config.discord.autoJoinOnLive,
    autoLeaveOnEnd: b.autoLeaveOnEnd !== undefined ? Boolean(b.autoLeaveOnEnd) : config.discord.autoLeaveOnEnd,
    autoPostCsv: b.autoPostCsv !== undefined ? Boolean(b.autoPostCsv) : config.discord.autoPostCsv,
  };
  saveConfig();
  logActivity('system', 'Discord Settings Saved', 'Updated server & channel targets', 'discord');
  broadcastStatus();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/discord/join', requireAuth, async (req, res) => {
  try {
    const b = req.body || {};
    const info = await joinSavedVoiceChannel(b.guildId, b.voiceChannelId);
    res.json({ ok: true, ...info, data: buildStatusPayload() });
  } catch (err) {
    res.status(400).json({ ok: false, error: err.message });
  }
});

app.post('/api/discord/leave', requireAuth, (_req, res) => {
  leaveVoiceChannel();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/discord/leave-server', requireAuth, async (req, res) => {
  try {
    const guildId = String((req.body && req.body.guildId) || '').trim();
    const guild = client.guilds.cache.get(guildId);
    if (!guild) return res.status(404).json({ ok: false, error: 'Server not found.' });
    const name = guild.name;
    await guild.leave();
    if (config.discord.guildId === guildId) {
      config.discord.guildId = '';
      config.discord.voiceChannelId = '';
      config.discord.textChannelId = '';
      saveConfig();
    }
    logActivity('system', 'Left Discord Server', name, 'discord');
    broadcastStatus();
    res.json({ ok: true, data: buildStatusPayload() });
  } catch (err) {
    res.status(400).json({ ok: false, error: err.message });
  }
});

// Platforms
app.post('/api/platforms/youtube', requireAuth, async (req, res) => {
  const b = req.body || {};
  config.youtube.enabled = Boolean(b.enabled);
  if (b.channelId !== undefined) config.youtube.channelId = String(b.channelId).trim();
  if (b.liveVideoId !== undefined) config.youtube.liveVideoId = String(b.liveVideoId).trim();
  if (b.apiKey && String(b.apiKey).trim()) config.youtube.apiKey = String(b.apiKey).trim();
  saveConfig();
  startYouTubeMonitor();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/platforms/kick', requireAuth, (req, res) => {
  const b = req.body || {};
  config.kick.enabled = Boolean(b.enabled);
  if (b.channelSlug !== undefined) config.kick.channelSlug = String(b.channelSlug).trim();
  if (b.chatroomId !== undefined) config.kick.chatroomId = String(b.chatroomId).trim();
  saveConfig();
  connectKick();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/platforms/streamelements', requireAuth, (req, res) => {
  const b = req.body || {};
  config.streamelements.enabled = Boolean(b.enabled);
  if (b.jwt && String(b.jwt).trim()) config.streamelements.jwt = String(b.jwt).trim();
  saveConfig();
  connectStreamElements();
  res.json({ ok: true, data: buildStatusPayload() });
});

// Audio & SFX
app.post('/api/audio/config', requireAuth, (req, res) => {
  const b = req.body || {};
  config.audio = {
    ...config.audio,
    sfxPreset: b.sfxPreset !== undefined ? String(b.sfxPreset) : config.audio.sfxPreset,
    customSfxUrl: b.customSfxUrl !== undefined ? String(b.customSfxUrl).trim() : config.audio.customSfxUrl,
    ttsEnabled: b.ttsEnabled !== undefined ? Boolean(b.ttsEnabled) : config.audio.ttsEnabled,
    ttsLang: b.ttsLang !== undefined ? String(b.ttsLang) : config.audio.ttsLang,
    ttsSpeed: b.ttsSpeed !== undefined ? Math.max(0.5, Math.min(1.5, Number(b.ttsSpeed))) : config.audio.ttsSpeed,
    volume: b.volume !== undefined ? Math.max(0.1, Math.min(1.5, Number(b.volume))) : config.audio.volume,
    minSuperchatAmount: b.minSuperchatAmount !== undefined ? Math.max(0, Number(b.minSuperchatAmount)) : config.audio.minSuperchatAmount,
    readMemberships: b.readMemberships !== undefined ? Boolean(b.readMemberships) : config.audio.readMemberships,
    readKickAlerts: b.readKickAlerts !== undefined ? Boolean(b.readKickAlerts) : config.audio.readKickAlerts,
    alertPrefix: b.alertPrefix !== undefined ? String(b.alertPrefix) : config.audio.alertPrefix,
  };
  saveConfig();
  logActivity('system', 'Audio & TTS Updated', `Preset: ${config.audio.sfxPreset} • Lang: ${config.audio.ttsLang}`, 'audio');
  broadcastStatus();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/audio/test', requireAuth, async (req, res) => {
  const b = req.body || {};
  await triggerAlert({
    platform: b.platform || 'youtube',
    type: 'test',
    author: b.author || 'Dhayre VIP',
    amountText: b.amountText || '₹500 Super Chat',
    amountValue: 500,
    currency: 'INR',
    message: b.message || 'Testing the upgraded Super Chat TTS alert system!',
  });
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/audio/skip', requireAuth, (_req, res) => {
  try {
    audioPlayer.stop(true);
  } catch (_) {}
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/audio/clear', requireAuth, (_req, res) => {
  audioQueue.length = 0;
  try {
    audioPlayer.stop(true);
  } catch (_) {}
  isPlayingAudio = false;
  broadcastStatus();
  res.json({ ok: true, data: buildStatusPayload() });
});

// Moderation & Auto-Chat
app.post('/api/mod/config', requireAuth, (req, res) => {
  const b = req.body || {};
  if (b.enabled !== undefined) config.mod.enabled = Boolean(b.enabled);
  if (b.youtubeClientId && String(b.youtubeClientId).trim()) config.mod.youtubeClientId = String(b.youtubeClientId).trim();
  if (b.youtubeClientSecret && String(b.youtubeClientSecret).trim()) config.mod.youtubeClientSecret = String(b.youtubeClientSecret).trim();
  if (b.kickClientId && String(b.kickClientId).trim()) config.mod.kickClientId = String(b.kickClientId).trim();
  if (b.kickClientSecret && String(b.kickClientSecret).trim()) config.mod.kickClientSecret = String(b.kickClientSecret).trim();
  if (b.kickBroadcasterUserId !== undefined) config.mod.kickBroadcasterUserId = String(b.kickBroadcasterUserId).trim();
  if (b.blockLinks !== undefined) config.mod.blockLinks = Boolean(b.blockLinks);
  if (b.blockCaps !== undefined) config.mod.blockCaps = Boolean(b.blockCaps);
  if (b.capsThreshold !== undefined) config.mod.capsThreshold = Number(b.capsThreshold) || 80;
  if (b.blockSpam !== undefined) config.mod.blockSpam = Boolean(b.blockSpam);
  if (Array.isArray(b.bannedWords)) config.mod.bannedWords = b.bannedWords.map((w) => String(w).trim()).filter(Boolean);
  if (b.timeoutSeconds !== undefined) config.mod.timeoutSeconds = Number(b.timeoutSeconds) || 300;
  if (b.autoCommentEnabled !== undefined) config.mod.autoCommentEnabled = Boolean(b.autoCommentEnabled);
  if (b.autoCommentIntervalMin !== undefined) config.mod.autoCommentIntervalMin = Math.max(1, Number(b.autoCommentIntervalMin) || 5);
  if (Array.isArray(b.autoComments)) config.mod.autoComments = b.autoComments.map((s) => String(s).trim()).filter(Boolean);
  if (Array.isArray(b.commands)) {
    config.mod.commands = b.commands
      .filter((c) => c && c.trigger && c.reply)
      .map((c) => ({ trigger: String(c.trigger).trim(), reply: String(c.reply).trim() }));
  }
  saveConfig();
  restartAutoCommentTimer();
  logActivity('mod', 'Moderation & Auto-Chat Saved', 'Updated rules and auto-replies', 'system');
  broadcastStatus();
  res.json({ ok: true, data: buildStatusPayload() });
});

app.post('/api/mod/send-chat', requireAuth, async (req, res) => {
  const b = req.body || {};
  const text = String(b.message || '').trim();
  const target = b.target || 'both';
  if (!text) return res.status(400).json({ ok: false, error: 'Message cannot be empty.' });

  const results = [];
  const errors = [];
  if (target === 'youtube' || target === 'both') {
    try {
      await sendYouTubeChatMessage(text);
      results.push('YouTube');
    } catch (e) {
      errors.push(`YouTube: ${e.message}`);
    }
  }
  if (target === 'kick' || target === 'both') {
    try {
      await sendKickChatMessage(text);
      results.push('Kick');
    } catch (e) {
      errors.push(`Kick: ${e.message}`);
    }
  }
  if (results.length === 0) {
    return res.status(400).json({ ok: false, error: errors.join(' | ') || 'No platform connected.' });
  }
  logActivity('mod', `Instant Chat Sent (${results.join(' & ')})`, text, 'system');
  res.json({ ok: true, sentTo: results, warnings: errors });
});

// OAuth routes for YouTube & Kick Mod
app.get('/auth/youtube', requireAuth, (_req, res) => {
  if (!config.mod.youtubeClientId) {
    return res.status(400).send('Save your YouTube OAuth Client ID and Secret in the dashboard first.');
  }
  const params = new URLSearchParams({
    client_id: config.mod.youtubeClientId,
    redirect_uri: `${PUBLIC_BASE_URL}/auth/youtube/callback`,
    response_type: 'code',
    scope: 'https://www.googleapis.com/auth/youtube.force-ssl',
    access_type: 'offline',
    prompt: 'consent',
  });
  res.redirect(`https://accounts.google.com/o/oauth2/v2/auth?${params.toString()}`);
});

app.get('/auth/youtube/callback', async (req, res) => {
  const code = req.query.code;
  if (!code) return res.status(400).send('Missing OAuth code.');
  try {
    const body = new URLSearchParams({
      code: String(code),
      client_id: config.mod.youtubeClientId,
      client_secret: config.mod.youtubeClientSecret,
      redirect_uri: `${PUBLIC_BASE_URL}/auth/youtube/callback`,
      grant_type: 'authorization_code',
    });
    const r = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body,
    });
    const data = await r.json();
    if (!data.refresh_token && !data.access_token) {
      return res.status(400).send(`OAuth failed: ${JSON.stringify(data)}`);
    }
    if (data.refresh_token) config.mod.youtubeRefreshToken = data.refresh_token;
    saveConfig();
    broadcastStatus();
    res.send(
      `<html><body style="font-family:sans-serif;background:#090b10;color:#fff;padding:32px;">
      <h2>YouTube Mod Connected</h2>
      <p>Optional: copy this <code>YOUTUBE_REFRESH_TOKEN</code> into Render Environment so it survives restarts:</p>
      <pre style="background:#161b26;padding:12px;border-radius:8px;overflow:auto;">${data.refresh_token || '(Reused existing token)'}</pre>
      <a href="/" style="color:#6366f1;">Return to Dashboard</a>
      </body></html>`
    );
  } catch (err) {
    res.status(500).send(`OAuth error: ${err.message}`);
  }
});

app.get('/auth/kick', requireAuth, (_req, res) => {
  if (!config.mod.kickClientId) {
    return res.status(400).send('Save your Kick Client ID and Secret in the dashboard first.');
  }
  const params = new URLSearchParams({
    client_id: config.mod.kickClientId,
    redirect_uri: `${PUBLIC_BASE_URL}/auth/kick/callback`,
    response_type: 'code',
    scope: 'chat:write moderation:ban',
  });
  res.redirect(`https://id.kick.com/oauth/authorize?${params.toString()}`);
});

app.get('/auth/kick/callback', async (req, res) => {
  const code = req.query.code;
  if (!code) return res.status(400).send('Missing Kick OAuth code.');
  try {
    const body = new URLSearchParams({
      code: String(code),
      client_id: config.mod.kickClientId,
      client_secret: config.mod.kickClientSecret,
      redirect_uri: `${PUBLIC_BASE_URL}/auth/kick/callback`,
      grant_type: 'authorization_code',
    });
    const r = await fetch('https://id.kick.com/oauth/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body,
    });
    const data = await r.json();
    if (!data.access_token) return res.status(400).send(`Kick OAuth failed: ${JSON.stringify(data)}`);
    config.mod.kickAccessToken = data.access_token;
    saveConfig();
    broadcastStatus();
    res.redirect('/');
  } catch (err) {
    res.status(500).send(`Kick OAuth error: ${err.message}`);
  }
});

// Session & CSV endpoints
app.post('/api/session/end', requireAuth, async (_req, res) => {
  const saved = await endAndSaveStreamSession('Manual End from Dashboard');
  res.json({ ok: true, session: saved, data: buildStatusPayload() });
});

app.get('/api/session/:id/csv', requireAuth, (req, res) => {
  const id = req.params.id;
  const target = id === 'current' ? currentSession : streamHistory.find((s) => s.id === id);
  if (!target) return res.status(404).json({ ok: false, error: 'Session not found.' });
  const csv = buildSessionCsv(target);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${id}.csv"`);
  res.send(csv);
});

// Config backup / restore
app.get('/api/config/export', requireAuth, (_req, res) => {
  const safe = JSON.parse(JSON.stringify(config));
  if (safe.youtube) safe.youtube.apiKey = '';
  if (safe.streamelements) safe.streamelements.jwt = '';
  if (safe.mod) {
    safe.mod.youtubeClientSecret = '';
    safe.mod.youtubeRefreshToken = '';
    safe.mod.kickClientSecret = '';
    safe.mod.kickAccessToken = '';
  }
  res.setHeader('Content-Type', 'application/json');
  res.setHeader('Content-Disposition', 'attachment; filename="dhayre-tts-config.json"');
  res.send(JSON.stringify(safe, null, 2));
});

app.post('/api/config/import', requireAuth, (req, res) => {
  try {
    const incoming = req.body && req.body.config;
    if (!incoming || typeof incoming !== 'object') {
      return res.status(400).json({ ok: false, error: 'Invalid config payload.' });
    }
    // Preserve existing secrets if incoming leaves them blank
    const preserved = {
      ytKey: config.youtube.apiKey,
      seJwt: config.streamelements.jwt,
      ytSec: config.mod.youtubeClientSecret,
      ytRef: config.mod.youtubeRefreshToken,
      kSec: config.mod.kickClientSecret,
      kTok: config.mod.kickAccessToken,
    };
    config = deepMerge(config, incoming);
    if (!config.youtube.apiKey) config.youtube.apiKey = preserved.ytKey;
    if (!config.streamelements.jwt) config.streamelements.jwt = preserved.seJwt;
    if (!config.mod.youtubeClientSecret) config.mod.youtubeClientSecret = preserved.ytSec;
    if (!config.mod.youtubeRefreshToken) config.mod.youtubeRefreshToken = preserved.ytRef;
    if (!config.mod.kickClientSecret) config.mod.kickClientSecret = preserved.kSec;
    if (!config.mod.kickAccessToken) config.mod.kickAccessToken = preserved.kTok;
    saveConfig();
    startYouTubeMonitor();
    connectKick();
    connectStreamElements();
    restartAutoCommentTimer();
    broadcastStatus();
    res.json({ ok: true, data: buildStatusPayload() });
  } catch (err) {
    res.status(400).json({ ok: false, error: err.message });
  }
});

// Global error guard (prevents Render crashes)
process.on('unhandledRejection', (err) => {
  console.error('[UnhandledRejection]', err && err.message ? err.message : err);
});
process.on('uncaughtException', (err) => {
  console.error('[UncaughtException]', err && err.message ? err.message : err);
});

// ============================================================================
// BOOTSTRAP
// ============================================================================
app.listen(PORT, () => {
  console.log(`[Server] Dhayre Alert TTS Dashboard running on port ${PORT}`);
  if (DISCORD_TOKEN) {
    client.login(DISCORD_TOKEN).catch((err) => {
      console.error('[Discord] Login failed:', err.message);
      logActivity('error', 'Discord Login Failed', err.message, 'discord');
    });
  } else {
    console.warn('[Discord] DISCORD_TOKEN is not set in environment.');
  }
  startYouTubeMonitor();
  connectKick();
  connectStreamElements();
  restartAutoCommentTimer();
});
