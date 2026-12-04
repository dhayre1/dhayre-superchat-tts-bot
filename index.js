/**
 * SuperChat TTS Alert Bot & Professional Dashboard (v1.2 - Error-Free Production Release)
 * Supports: YouTube Live (Super Chats, Super Stickers, Memberships - Hybrid 0-Quota + 10m API Fallback),
 *           StreamElements (Tips, Super Chats, Memberships),
 *           Kick (Subscriptions, Gifted Subs, Kicks/Tips),
 *           Custom JSON Webhook & Dashboard Test Simulator.
 * Output:   Discord Voice Channel (Intro SFX + Multi-language TTS) + Rich Text Embeds
 * Hosting:  Render-ready (includes /health keep-alive endpoint for cron-job.org)
 */

const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { Readable } = require('stream');
const express = require('express');
const ffmpegPath = require('ffmpeg-static');
if (ffmpegPath) {
  process.env.FFMPEG_PATH = ffmpegPath;
}

const {
  Client,
  Events,
  GatewayIntentBits,
  EmbedBuilder,
  AttachmentBuilder,
  PermissionsBitField,
  ActivityType,
  ChannelType,
} = require('discord.js');

const {
  joinVoiceChannel,
  createAudioPlayer,
  createAudioResource,
  AudioPlayerStatus,
  VoiceConnectionStatus,
  entersState,
  getVoiceConnection,
  NoSubscriberBehavior,
  StreamType,
} = require('@discordjs/voice');

const { io: ioClient } = require('socket.io-client');
const WebSocket = require('ws');

// ============================================================================
// 1. CONFIGURATION & PERSISTENCE
// ============================================================================
const PORT = Number(process.env.PORT) || 3000;
const DISCORD_TOKEN = (process.env.DISCORD_TOKEN || '').trim();
const DASHBOARD_PASSWORD = (process.env.DASHBOARD_PASSWORD || 'superchat2026').trim();
const WEBHOOK_SECRET = (process.env.WEBHOOK_SECRET || crypto.randomBytes(12).toString('hex')).trim();
const CONFIG_PATH = path.join(__dirname, 'config.json');
const SESSIONS_PATH = path.join(__dirname, 'sessions.json');
const SFX_DIR = path.join(os.tmpdir(), 'superchat-tts-sfx');

const DEFAULT_CONFIG = {
  bot: {
    prefix: '!',
    statusText: 'Super Chats & Alerts',
    embedBrand: 'SuperChat TTS Alerts',
  },
  discord: {
    guildId: process.env.DEFAULT_GUILD_ID || '',
    voiceChannelId: process.env.DEFAULT_VOICE_CHANNEL_ID || '',
    textChannelId: process.env.DEFAULT_TEXT_CHANNEL_ID || '',
    enableVoiceTTS: true,
    enableTextEmbed: true,
    autoRejoinVC: true,
  },
  audio: {
    introSfx: 'fanfare', // fanfare | chime | coin | neon | custom | none
    customSfxUrl: '',
    sfxVolume: 0.9,
    ttsVolume: 1.0,
    ttsLang: 'en-IN', // en-IN, hi, en-US, en-GB, ta, te, mr, bn, es
    sfxPauseMs: 300,
    maxTtsChars: 240,
    minAmount: 0,
    bannedWords: [],
  },
  templates: {
    superchat: '{user} sent a {amount} Super Chat on YouTube! {message}',
    supersticker: '{user} sent a {amount} Super Sticker on YouTube!',
    membership: 'Welcome {user} to the channel membership on {platform}! {message}',
    giftedsub: '{user} gifted {count} memberships on {platform}!',
    tip: '{user} donated {amount} via {platform}! {message}',
    subscription: '{user} just subscribed on {platform}! {message}',
    gift: '{user} sent {amount} on {platform}! {message}',
  },
  platforms: {
    youtube: {
      enabled: Boolean(process.env.YOUTUBE_API_KEY && (process.env.YOUTUBE_VIDEO_ID || process.env.YOUTUBE_CHANNEL_ID)),
      apiKey: process.env.YOUTUBE_API_KEY || '',
      videoId: process.env.YOUTUBE_VIDEO_ID || '',
      channelId: process.env.YOUTUBE_CHANNEL_ID || '',
      pollIntervalSec: 8,
    },
    streamelements: {
      enabled: Boolean(process.env.STREAMELEMENTS_JWT),
      jwtToken: process.env.STREAMELEMENTS_JWT || '',
    },
    kick: {
      enabled: Boolean(process.env.KICK_CHANNEL || process.env.KICK_CHATROOM_ID),
      channel: process.env.KICK_CHANNEL || '',
      chatroomId: process.env.KICK_CHATROOM_ID || '',
    },
  },
};

function deepMerge(target, source) {
  const out = { ...target };
  for (const key of Object.keys(source || {})) {
    if (
      source[key] &&
      typeof source[key] === 'object' &&
      !Array.isArray(source[key]) &&
      target[key] &&
      typeof target[key] === 'object' &&
      !Array.isArray(target[key])
    ) {
      out[key] = deepMerge(target[key], source[key]);
    } else if (source[key] !== undefined) {
      out[key] = source[key];
    }
  }
  return out;
}

function loadConfig() {
  try {
    if (fs.existsSync(CONFIG_PATH)) {
      const raw = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
      return deepMerge(DEFAULT_CONFIG, raw);
    }
  } catch (err) {
    console.error('[Config] Failed to load config.json, using defaults:', err.message);
  }
  return deepMerge(DEFAULT_CONFIG, {});
}

let config = loadConfig();

function saveConfig() {
  try {
    fs.writeFileSync(CONFIG_PATH, JSON.stringify(config, null, 2), 'utf8');
  } catch (err) {
    console.error('[Config] Failed to save config.json:', err.message);
  }
}

// ============================================================================
// 1B. STREAM SESSION TRACKER, SUPER CHAT & JEWELS CALCULATOR
// ============================================================================
function createEmptySession(title = 'Live Stream Session') {
  return {
    id: crypto.randomUUID(),
    title,
    startedAt: Date.now(),
    endedAt: null,
    status: 'active',
    items: [],
  };
}

function loadSessions() {
  try {
    if (fs.existsSync(SESSIONS_PATH)) {
      const parsed = JSON.parse(fs.readFileSync(SESSIONS_PATH, 'utf8'));
      if (parsed && typeof parsed === 'object') {
        return {
          current: parsed.current || createEmptySession(),
          saved: Array.isArray(parsed.saved) ? parsed.saved : [],
        };
      }
    }
  } catch (err) {
    console.error('[Sessions] Failed to load sessions.json:', err.message);
  }
  return { current: createEmptySession(), saved: [] };
}

let sessionStore = loadSessions();

function saveSessions() {
  try {
    fs.writeFileSync(SESSIONS_PATH, JSON.stringify(sessionStore, null, 2), 'utf8');
  } catch (err) {
    console.error('[Sessions] Failed to save sessions.json:', err.message);
  }
}

function extractCurrency(amountDisplay) {
  const s = String(amountDisplay || '').trim();
  if (!s) return 'INR';
  if (s.includes('₹') || /INR/i.test(s)) return 'INR';
  if (s.includes('$') || /USD/i.test(s)) return 'USD';
  if (s.includes('€') || /EUR/i.test(s)) return 'EUR';
  if (s.includes('£') || /GBP/i.test(s)) return 'GBP';
  const m = s.match(/^([A-Z]{2,4})\s/);
  return m ? m[1] : 'OTHER';
}

function calculateSessionSummary(session) {
  const items = Array.isArray(session?.items) ? session.items : [];
  const superChatTotals = {};
  const tipTotals = {};
  const giftBreakdown = {};
  const supporterScores = {};

  let superChatCount = 0;
  let superStickerCount = 0;
  let giftCount = 0;
  let totalJewels = 0;
  let membershipCount = 0;
  let giftedSubsCount = 0;
  let tipCount = 0;

  for (const item of items) {
    if (item.platform === 'test') continue;
    const amt = Number(item.amountNumeric) || 0;
    const cur = extractCurrency(item.amountDisplay);
    const user = item.user || 'Viewer';

    if (item.type === 'superchat' || item.type === 'supersticker') {
      if (item.type === 'superchat') superChatCount += 1;
      else superStickerCount += 1;
      superChatTotals[cur] = Number(((superChatTotals[cur] || 0) + amt).toFixed(2));
      supporterScores[user] = (supporterScores[user] || 0) + Math.max(1, amt);
    } else if (item.type === 'gift') {
      const cnt = Number(item.count) || 1;
      giftCount += cnt;
      totalJewels += amt;
      const gName = item.giftName || item.amountDisplay || 'Gift';
      giftBreakdown[gName] = (giftBreakdown[gName] || 0) + cnt;
      supporterScores[user] = (supporterScores[user] || 0) + Math.max(1, amt);
    } else if (item.type === 'membership' || item.type === 'subscription') {
      membershipCount += 1;
      supporterScores[user] = (supporterScores[user] || 0) + 50;
    } else if (item.type === 'giftedsub') {
      const cnt = Number(item.count) || 1;
      giftedSubsCount += cnt;
      supporterScores[user] = (supporterScores[user] || 0) + cnt * 50;
    } else if (item.type === 'tip') {
      tipCount += 1;
      tipTotals[cur] = Number(((tipTotals[cur] || 0) + amt).toFixed(2));
      supporterScores[user] = (supporterScores[user] || 0) + Math.max(1, amt);
    }
  }

  let topSupporter = null;
  let bestScore = 0;
  for (const [name, score] of Object.entries(supporterScores)) {
    if (score > bestScore) {
      bestScore = score;
      topSupporter = name;
    }
  }

  // YouTube Jewels: 2 Jewels = 1 Ruby = $0.01 USD (approximate creator value)
  const estimatedRubies = Math.floor(totalJewels / 2);
  const estimatedGiftUsd = Number((estimatedRubies * 0.01).toFixed(2));

  return {
    totalEvents: items.filter((i) => i.platform !== 'test').length,
    superChatCount,
    superStickerCount,
    superChatTotals,
    giftCount,
    totalJewels,
    estimatedRubies,
    estimatedGiftUsd,
    giftBreakdown,
    membershipCount,
    giftedSubsCount,
    tipCount,
    tipTotals,
    topSupporter,
  };
}

function formatTotalsMap(map) {
  const entries = Object.entries(map || {}).filter(([, v]) => v > 0);
  if (entries.length === 0) return 'None';
  const sym = { INR: '₹', USD: '$', EUR: '€', GBP: '£' };
  return entries.map(([cur, val]) => `${sym[cur] || cur + ' '}${val}`).join(' + ');
}

function buildSessionCsv(session) {
  const esc = (v) => `"${String(v ?? '').replace(/"/g, '""')}"`;
  const rows = [
    ['Timestamp', 'Platform', 'Type', 'Viewer', 'Amount / Gift', 'Numeric / Jewels', 'Count', 'Message'].join(','),
  ];
  for (const item of session?.items || []) {
    rows.push(
      [
        new Date(item.timestamp).toISOString(),
        item.platform,
        item.type,
        item.user,
        item.amountDisplay,
        item.amountNumeric,
        item.count || 1,
        item.message,
      ]
        .map(esc)
        .join(',')
    );
  }
  return rows.join('\n');
}

async function postSessionSummaryEmbed(savedSession) {
  if (!config.discord.enableTextEmbed || !config.discord.textChannelId) return;
  try {
    const channel = await client.channels.fetch(config.discord.textChannelId);
    if (!channel || !channel.isTextBased()) return;
    const s = savedSession.summary;
    const giftsList = Object.entries(s.giftBreakdown || {})
      .map(([k, v]) => `${k} ×${v}`)
      .join(', ');

    const embed = new EmbedBuilder()
      .setColor(0x6366f1)
      .setTitle(`Stream Summary • ${savedSession.title}`)
      .addFields(
        {
          name: 'Super Chats & Stickers',
          value: `**${formatTotalsMap(s.superChatTotals)}** (${s.superChatCount} SC, ${s.superStickerCount} Stickers)`,
          inline: false,
        },
        {
          name: 'YouTube Gifts & Jewels',
          value: `**${s.totalJewels} Jewels** (${s.giftCount} gifts${s.estimatedGiftUsd ? ` • ~$${s.estimatedGiftUsd}` : ''})${giftsList ? `
${giftsList}` : ''}`,
          inline: false,
        },
        {
          name: 'Memberships & Tips',
          value: `**${s.membershipCount}** Memberships • **${s.giftedSubsCount}** Gifted Subs • Tips: **${formatTotalsMap(s.tipTotals)}**`,
          inline: false,
        }
      )
      .setTimestamp(new Date(savedSession.endedAt || Date.now()))
      .setFooter({ text: `${config.bot.embedBrand || 'SuperChat TTS Alerts'} • Top Supporter: ${s.topSupporter || 'N/A'}` });

    const dateTag = new Date(savedSession.endedAt || Date.now()).toISOString().slice(0, 10);
    const csvBuffer = Buffer.from(buildSessionCsv(savedSession), 'utf8');
    const csvFile = new AttachmentBuilder(csvBuffer, { name: `stream-summary-${dateTag}.csv` });
    await channel.send({ embeds: [embed], files: [csvFile] });
  } catch (err) {
    console.error('[Sessions] Failed to post summary embed:', err.message);
  }
}

async function finalizeCurrentSession(reason = 'manual', postToDiscord = true) {
  const cur = sessionStore.current;
  const summary = calculateSessionSummary(cur);
  if (reason === 'auto' && summary.totalEvents === 0) {
    return null;
  }
  const finalized = {
    ...cur,
    endedAt: Date.now(),
    status: 'saved',
    reason,
    summary,
  };
  sessionStore.saved.unshift(finalized);
  if (sessionStore.saved.length > 50) sessionStore.saved.pop();
  sessionStore.current = createEmptySession();
  saveSessions();
  if (postToDiscord) {
    postSessionSummaryEmbed(finalized).catch(() => {});
  }
  return finalized;
}


const runtime = {
  startedAt: Date.now(),
  totalAlerts: 0,
  totalByPlatform: { youtube: 0, streamelements: 0, kick: 0, webhook: 0, test: 0 },
  queue: [],
  isPlaying: false,
  isPaused: false,
  currentAlert: null,
  history: [],
  connectors: {
    youtube: { status: 'offline', detail: 'Not started', liveChatId: null },
    streamelements: { status: 'offline', detail: 'Not started' },
    kick: { status: 'offline', detail: 'Not started', chatroomId: null },
  },
};

// ============================================================================
// 2. BUILT-IN STUDIO INTRO SFX GENERATOR (PURE PCM WAV)
// ============================================================================
function createWavBuffer(samplesFloat, sampleRate = 48000) {
  const numChannels = 2;
  const bytesPerSample = 2;
  const blockAlign = numChannels * bytesPerSample;
  const byteRate = sampleRate * blockAlign;
  const dataSize = samplesFloat.length * blockAlign;
  const buffer = Buffer.alloc(44 + dataSize);

  buffer.write('RIFF', 0);
  buffer.writeUInt32LE(36 + dataSize, 4);
  buffer.write('WAVE', 8);
  buffer.write('fmt ', 12);
  buffer.writeUInt32LE(16, 16);
  buffer.writeUInt16LE(1, 20);
  buffer.writeUInt16LE(numChannels, 22);
  buffer.writeUInt32LE(sampleRate, 24);
  buffer.writeUInt32LE(byteRate, 28);
  buffer.writeUInt16LE(blockAlign, 32);
  buffer.writeUInt16LE(16, 34);
  buffer.write('data', 36);
  buffer.writeUInt32LE(dataSize, 40);

  let offset = 44;
  for (let i = 0; i < samplesFloat.length; i++) {
    const s = Math.max(-1, Math.min(1, samplesFloat[i]));
    const int16 = s < 0 ? Math.round(s * 32768) : Math.round(s * 32767);
    buffer.writeInt16LE(int16, offset);
    buffer.writeInt16LE(int16, offset + 2);
    offset += 4;
  }
  return buffer;
}

function synthNotes(notes, totalSec, sampleRate = 48000) {
  const totalSamples = Math.floor(totalSec * sampleRate);
  const out = new Float32Array(totalSamples);

  for (const note of notes) {
    const startIdx = Math.floor(note.start * sampleRate);
    const lenIdx = Math.floor(note.dur * sampleRate);
    const attack = Math.max(1, Math.floor((note.attack || 0.012) * sampleRate));
    const release = Math.max(1, Math.floor((note.release || 0.18) * sampleRate));
    const amp = note.amp || 0.35;
    const wave = note.wave || 'sine';

    for (let i = 0; i < lenIdx && startIdx + i < totalSamples; i++) {
      const t = i / sampleRate;
      let env = 1;
      if (i < attack) env = i / attack;
      else if (i > lenIdx - release) env = Math.max(0, (lenIdx - i) / release);

      const phase = 2 * Math.PI * note.freq * t;
      let val = Math.sin(phase);
      if (wave === 'bell') {
        val =
          0.65 * Math.sin(phase) +
          0.25 * Math.sin(phase * 2) * Math.exp(-t * 4) +
          0.1 * Math.sin(phase * 3) * Math.exp(-t * 7);
      } else if (wave === 'synth') {
        val = 0.6 * Math.sin(phase) + 0.3 * Math.sin(phase * 2) + 0.1 * Math.sin(phase * 0.5);
      } else if (wave === 'arcade') {
        val = (Math.sin(phase) >= 0 ? 0.5 : -0.5) * 0.55 + 0.45 * Math.sin(phase);
      }
      out[startIdx + i] += val * env * amp;
    }
  }

  for (let i = 0; i < totalSamples; i++) {
    out[i] = Math.tanh(out[i] * 1.15);
  }
  return createWavBuffer(out, sampleRate);
}

function generateBuiltInSfx() {
  if (!fs.existsSync(SFX_DIR)) fs.mkdirSync(SFX_DIR, { recursive: true });

  const fanfare = synthNotes(
    [
      { freq: 523.25, start: 0.0, dur: 0.22, wave: 'synth', amp: 0.32 },
      { freq: 659.25, start: 0.1, dur: 0.24, wave: 'synth', amp: 0.34 },
      { freq: 783.99, start: 0.2, dur: 0.26, wave: 'synth', amp: 0.36 },
      { freq: 1046.5, start: 0.32, dur: 0.72, wave: 'bell', amp: 0.42, release: 0.45 },
      { freq: 523.25, start: 0.32, dur: 0.72, wave: 'sine', amp: 0.22, release: 0.45 },
      { freq: 783.99, start: 0.32, dur: 0.72, wave: 'sine', amp: 0.2, release: 0.45 },
    ],
    1.1
  );

  const chime = synthNotes(
    [
      { freq: 880.0, start: 0.0, dur: 0.45, wave: 'bell', amp: 0.38, release: 0.35 },
      { freq: 1174.66, start: 0.12, dur: 0.5, wave: 'bell', amp: 0.36, release: 0.38 },
      { freq: 1760.0, start: 0.24, dur: 0.65, wave: 'bell', amp: 0.32, release: 0.48 },
    ],
    0.95
  );

  const coin = synthNotes(
    [
      { freq: 987.77, start: 0.0, dur: 0.11, wave: 'arcade', amp: 0.36, release: 0.04 },
      { freq: 1318.51, start: 0.1, dur: 0.48, wave: 'arcade', amp: 0.38, release: 0.32 },
    ],
    0.65
  );

  const neon = synthNotes(
    [
      { freq: 440.0, start: 0.0, dur: 0.18, wave: 'synth', amp: 0.34 },
      { freq: 659.25, start: 0.09, dur: 0.22, wave: 'synth', amp: 0.35 },
      { freq: 880.0, start: 0.18, dur: 0.55, wave: 'bell', amp: 0.4, release: 0.38 },
      { freq: 220.0, start: 0.18, dur: 0.55, wave: 'sine', amp: 0.24, release: 0.38 },
    ],
    0.8
  );

  fs.writeFileSync(path.join(SFX_DIR, 'fanfare.wav'), fanfare);
  fs.writeFileSync(path.join(SFX_DIR, 'chime.wav'), chime);
  fs.writeFileSync(path.join(SFX_DIR, 'coin.wav'), coin);
  fs.writeFileSync(path.join(SFX_DIR, 'neon.wav'), neon);
  console.log('[SFX] Built-in studio intro sound effects generated in', SFX_DIR);
}

generateBuiltInSfx();

// ============================================================================
// 3. DISCORD CLIENT & VOICE AUDIO ENGINE
// ============================================================================
const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildVoiceStates,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
  ],
});

const audioPlayer = createAudioPlayer({
  behaviors: { noSubscriber: NoSubscriberBehavior.Pause },
});

let currentVoiceConnection = null;

audioPlayer.on('error', (err) => {
  console.error('[AudioPlayer] Playback error:', err.message);
});

async function connectToVoiceChannel(guildId, voiceChannelId) {
  const guild = client.guilds.cache.get(guildId);
  if (!guild) throw new Error('Bot is not in the selected Discord server.');
  const channel = guild.channels.cache.get(voiceChannelId);
  if (!channel || (channel.type !== ChannelType.GuildVoice && channel.type !== ChannelType.GuildStageVoice)) {
    throw new Error('Selected channel is not a valid Voice Channel.');
  }

  const existing = getVoiceConnection(guild.id);
  if (existing) {
    try {
      existing.destroy();
    } catch {}
  }

  const connection = joinVoiceChannel({
    channelId: channel.id,
    guildId: guild.id,
    adapterCreator: guild.voiceAdapterCreator,
    selfDeaf: true,
    selfMute: false,
  });

  connection.on(VoiceConnectionStatus.Disconnected, async () => {
    try {
      await Promise.race([
        entersState(connection, VoiceConnectionStatus.Signalling, 5000),
        entersState(connection, VoiceConnectionStatus.Connecting, 5000),
      ]);
    } catch {
      try {
        connection.destroy();
      } catch {}
      currentVoiceConnection = null;
      if (config.discord.autoRejoinVC && config.discord.guildId && config.discord.voiceChannelId) {
        setTimeout(() => {
          connectToVoiceChannel(config.discord.guildId, config.discord.voiceChannelId).catch(() => {});
        }, 5000);
      }
    }
  });

  await entersState(connection, VoiceConnectionStatus.Ready, 30000);
  connection.subscribe(audioPlayer);
  currentVoiceConnection = connection;

  config.discord.guildId = guild.id;
  config.discord.voiceChannelId = channel.id;
  saveConfig();

  console.log(`[Voice] Connected to #${channel.name} in ${guild.name}`);
  return { guildName: guild.name, channelName: channel.name };
}

function leaveVoiceChannel() {
  if (currentVoiceConnection) {
    try {
      currentVoiceConnection.destroy();
    } catch {}
    currentVoiceConnection = null;
  } else if (config.discord.guildId) {
    const conn = getVoiceConnection(config.discord.guildId);
    if (conn) conn.destroy();
  }
  audioPlayer.stop(true);
  runtime.isPlaying = false;
  runtime.currentAlert = null;
}

function playResourceAndWait(resource, volume = 1.0) {
  return new Promise((resolve) => {
    if (resource.volume) {
      resource.volume.setVolume(Math.max(0, Math.min(2, Number(volume) || 1)));
    }

    const onIdle = () => {
      cleanup();
      resolve();
    };
    const onError = (err) => {
      console.error('[Audio] Resource playback error:', err.message);
      cleanup();
      resolve();
    };
    const cleanup = () => {
      audioPlayer.off(AudioPlayerStatus.Idle, onIdle);
      audioPlayer.off('error', onError);
    };

    audioPlayer.once(AudioPlayerStatus.Idle, onIdle);
    audioPlayer.once('error', onError);
    audioPlayer.play(resource);
  });
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function splitTtsText(text, maxLen = 180) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim();
  if (!clean) return [];
  const words = clean.split(' ');
  const chunks = [];
  let current = '';

  for (const word of words) {
    if ((current + ' ' + word).trim().length <= maxLen) {
      current = (current + ' ' + word).trim();
    } else {
      if (current) chunks.push(current);
      if (word.length > maxLen) {
        for (let i = 0; i < word.length; i += maxLen) {
          chunks.push(word.slice(i, i + maxLen));
        }
        current = '';
      } else {
        current = word;
      }
    }
  }
  if (current) chunks.push(current);
  return chunks;
}

async function fetchTtsBuffer(text, lang = 'en-IN') {
  const url =
    'https://translate.google.com/translate_tts?ie=UTF-8' +
    `&q=${encodeURIComponent(text)}` +
    `&tl=${encodeURIComponent(lang)}` +
    '&client=tw-ob';

  const res = await fetch(url, {
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
      Referer: 'https://translate.google.com/',
    },
  });
  if (!res.ok) throw new Error(`TTS HTTP ${res.status}`);
  const arr = await res.arrayBuffer();
  return Buffer.from(arr);
}

async function playIntroSfx() {
  const sfxChoice = config.audio.introSfx || 'fanfare';
  if (sfxChoice === 'none') return;

  try {
    let resource = null;
    if (sfxChoice === 'custom' && config.audio.customSfxUrl) {
      const res = await fetch(config.audio.customSfxUrl);
      if (!res.ok) throw new Error(`Custom SFX HTTP ${res.status}`);
      const buf = Buffer.from(await res.arrayBuffer());
      resource = createAudioResource(Readable.from(buf), { inlineVolume: true });
    } else {
      const safeName = ['fanfare', 'chime', 'coin', 'neon'].includes(sfxChoice) ? sfxChoice : 'fanfare';
      const filePath = path.join(SFX_DIR, `${safeName}.wav`);
      if (fs.existsSync(filePath)) {
        resource = createAudioResource(filePath, {
          inputType: StreamType.Arbitrary,
          inlineVolume: true,
        });
      }
    }

    if (resource) {
      await playResourceAndWait(resource, config.audio.sfxVolume);
      const pause = Number(config.audio.sfxPauseMs) || 300;
      if (pause > 0) await sleep(pause);
    }
  } catch (err) {
    console.error('[SFX] Failed to play intro SFX:', err.message);
  }
}

async function playTtsAnnouncement(text) {
  const chunks = splitTtsText(text, 180);
  const lang = config.audio.ttsLang || 'en-IN';

  for (const chunk of chunks) {
    try {
      const buf = await fetchTtsBuffer(chunk, lang);
      const resource = createAudioResource(Readable.from(buf), { inlineVolume: true });
      await playResourceAndWait(resource, config.audio.ttsVolume);
    } catch (err) {
      console.error('[TTS] Failed to play chunk:', err.message);
    }
  }
}

async function processAudioQueue() {
  if (runtime.isPlaying || runtime.isPaused) return;
  if (runtime.queue.length === 0) return;

  if (!currentVoiceConnection && config.discord.guildId && config.discord.voiceChannelId) {
    try {
      await connectToVoiceChannel(config.discord.guildId, config.discord.voiceChannelId);
    } catch (err) {
      console.error('[Voice] Auto-connect failed before alert playback:', err.message);
      runtime.queue.shift();
      return;
    }
  }

  if (!currentVoiceConnection) {
    console.warn('[Voice] Alert skipped for TTS: Bot is not connected to a Voice Channel.');
    runtime.queue.shift();
    return;
  }

  runtime.isPlaying = true;
  while (runtime.queue.length > 0 && !runtime.isPaused) {
    const alert = runtime.queue.shift();
    runtime.currentAlert = alert;
    try {
      await playIntroSfx();
      if (alert.ttsText) {
        await playTtsAnnouncement(alert.ttsText);
      }
    } catch (err) {
      console.error('[Queue] Error playing alert:', err.message);
    }
    runtime.currentAlert = null;
    await sleep(350);
  }
  runtime.isPlaying = false;
}

// ============================================================================
// 4. ALERT FORMATTING, FILTERING & DISCORD EMBEDS
// ============================================================================
function sanitizeMessage(msg) {
  let text = String(msg || '').replace(/https?:\/\/\S+/gi, 'link').trim();
  const banned = Array.isArray(config.audio.bannedWords) ? config.audio.bannedWords : [];
  for (const word of banned) {
    const cleanWord = String(word || '').trim();
    if (!cleanWord) continue;
    const escaped = cleanWord.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    text = text.replace(new RegExp(`\\b${escaped}\\b`, 'gi'), 'beep');
  }
  const maxChars = Number(config.audio.maxTtsChars) || 240;
  if (text.length > maxChars) {
    text = text.slice(0, maxChars).trim() + '...';
  }
  return text;
}

function buildTtsText(alert) {
  const tpl =
    config.templates[alert.type] ||
    config.templates.superchat ||
    '{user} sent {amount} on {platform}! {message}';

  const platformNames = {
    youtube: 'YouTube',
    streamelements: 'StreamElements',
    kick: 'Kick',
    webhook: 'Stream',
    test: 'Test Alert',
  };

  const cleanMsg = sanitizeMessage(alert.message);
  return tpl
    .replace(/\{user\}/gi, alert.user || 'Someone')
    .replace(/\{amount\}/gi, alert.amountDisplay || '')
    .replace(/\{message\}/gi, cleanMsg)
    .replace(/\{platform\}/gi, platformNames[alert.platform] || alert.platform)
    .replace(/\{count\}/gi, String(alert.count || 1))
    .replace(/\s+/g, ' ')
    .trim();
}

function getEmbedColor(alert) {
  if (alert.platform === 'kick') return 0x53fc18;
  if (alert.platform === 'streamelements') return 0x7c3aed;
  if (alert.type === 'membership' || alert.type === 'giftedsub') return 0x10b981;
  if (alert.type === 'gift') return 0xffb300;

  const val = Number(alert.amountNumeric) || 0;
  if (val >= 2000) return 0xe62117;
  if (val >= 1000) return 0xe91e63;
  if (val >= 500) return 0xf57c00;
  if (val >= 200) return 0xffca28;
  if (val >= 100) return 0x1de9b6;
  return 0x1e88e5;
}

async function sendDiscordEmbed(alert) {
  if (!config.discord.enableTextEmbed || !config.discord.textChannelId) return;
  try {
    const channel = await client.channels.fetch(config.discord.textChannelId);
    if (!channel || !channel.isTextBased()) return;

    const platformLabels = {
      youtube: 'YouTube Live',
      streamelements: 'StreamElements',
      kick: 'Kick',
      webhook: 'Custom Webhook',
      test: 'Dashboard Test',
    };

    const typeLabels = {
      superchat: 'SUPER CHAT',
      supersticker: 'SUPER STICKER',
      membership: 'NEW MEMBERSHIP',
      giftedsub: 'GIFTED SUBS',
      tip: 'DONATION / TIP',
      subscription: 'NEW SUBSCRIBER',
      gift: 'YOUTUBE GIFT',
    };

    const title = `${typeLabels[alert.type] || 'STREAM ALERT'} • ${alert.user}`;
    const embed = new EmbedBuilder()
      .setColor(getEmbedColor(alert))
      .setAuthor({ name: `${platformLabels[alert.platform] || alert.platform} Alert` })
      .setTitle(title)
      .setTimestamp(new Date(alert.timestamp))
      .setFooter({ text: config.bot.embedBrand || 'SuperChat TTS Alerts' });

    const fields = [];
    if (alert.amountDisplay) {
      fields.push({ name: 'Amount', value: `**${alert.amountDisplay}**`, inline: true });
    }
    if (alert.count && alert.count > 1) {
      fields.push({ name: 'Count', value: `**${alert.count}x**`, inline: true });
    }
    fields.push({ name: 'Platform', value: platformLabels[alert.platform] || alert.platform, inline: true });
    if (fields.length > 0) embed.addFields(fields);

    if (alert.thumbnailUrl) {
      embed.setThumbnail(alert.thumbnailUrl);
    }
    if (alert.message) {
      embed.setDescription(`> ${alert.message.slice(0, 1000)}`);
    }

    await channel.send({ embeds: [embed] });
  } catch (err) {
    console.error('[Discord] Failed to send embed:', err.message);
  }
}

async function dispatchAlert(rawAlert) {
  const amountNum = Number(rawAlert.amountNumeric) || 0;
  const minAmount = Number(config.audio.minAmount) || 0;

  if (
    minAmount > 0 &&
    ['superchat', 'supersticker', 'tip'].includes(rawAlert.type) &&
    amountNum > 0 &&
    amountNum < minAmount &&
    rawAlert.platform !== 'test'
  ) {
    console.log(`[Filter] Ignored ${rawAlert.user} (${amountNum} < min ${minAmount})`);
    return { skipped: true, reason: 'Below minimum amount' };
  }

  const alert = {
    id: crypto.randomUUID(),
    platform: rawAlert.platform || 'test',
    type: rawAlert.type || 'superchat',
    user: String(rawAlert.user || 'Viewer').slice(0, 80),
    amountDisplay: rawAlert.amountDisplay || '',
    amountNumeric: amountNum,
    count: Number(rawAlert.count) || 1,
    giftName: rawAlert.giftName || '',
    message: String(rawAlert.message || '').trim(),
    thumbnailUrl: rawAlert.thumbnailUrl || '',
    timestamp: Date.now(),
  };

  alert.ttsText = buildTtsText(alert);

  runtime.totalAlerts += 1;
  runtime.totalByPlatform[alert.platform] = (runtime.totalByPlatform[alert.platform] || 0) + 1;
  runtime.history.unshift(alert);
  if (runtime.history.length > 100) runtime.history.pop();

  if (alert.platform !== 'test') {
    sessionStore.current.items.unshift(alert);
    if (sessionStore.current.items.length > 500) sessionStore.current.items.pop();
    saveSessions();
  }

  console.log(`[Alert] [${alert.platform.toUpperCase()}] ${alert.type} | ${alert.user} | ${alert.amountDisplay} | ${alert.message}`);

  sendDiscordEmbed(alert).catch(() => {});

  if (config.discord.enableVoiceTTS) {
    runtime.queue.push(alert);
    processAudioQueue();
  }

  return { skipped: false, alert };
}

// ============================================================================
// 5. PLATFORM CONNECTOR A: YOUTUBE LIVE (HYBRID 0-QUOTA + 10m API FALLBACK)
// ============================================================================
let ytTimer = null;
let ytNextPageToken = null;
let lastYtSearchAt = 0;
const ytSeenIds = new Set();

function stopYouTubeConnector() {
  if (ytTimer) {
    clearTimeout(ytTimer);
    ytTimer = null;
  }
  ytNextPageToken = null;
  runtime.connectors.youtube = { status: 'offline', detail: 'Disconnected', liveChatId: null };
}

function extractYouTubeVideoId(input) {
  const raw = String(input || '').trim();
  if (!raw) return '';
  if (/^[a-zA-Z0-9_-]{11}$/.test(raw)) return raw;
  const m = raw.match(/(?:v=|youtu\.be\/|\/live\/|\/shorts\/)([a-zA-Z0-9_-]{11})/);
  return m ? m[1] : '';
}

async function fetchLiveChatForVideo(videoId, apiKey) {
  const vidUrl =
    'https://www.googleapis.com/youtube/v3/videos?part=liveStreamingDetails,snippet' +
    `&id=${encodeURIComponent(videoId)}` +
    `&key=${encodeURIComponent(apiKey.trim())}`;
  const vRes = await fetch(vidUrl);
  const vData = await vRes.json();
  if (!vRes.ok) throw new Error(vData.error?.message || `YouTube Video HTTP ${vRes.status}`);
  const item = vData.items?.[0];
  const liveChatId = item?.liveStreamingDetails?.activeLiveChatId;
  if (!liveChatId) return null;
  return { liveChatId, title: item?.snippet?.title || videoId };
}

async function resolveYouTubeLiveChatId() {
  const { apiKey, videoId, channelId } = config.platforms.youtube;
  const manualVideoId = extractYouTubeVideoId(videoId);
  const cleanChannelId = String(channelId || '').trim();

  // If user pasted a manual Video ID (or URL), try it first; if ended & Channel ID exists, fall back to auto-detect
  if (manualVideoId) {
    const manualResult = await fetchLiveChatForVideo(manualVideoId, apiKey);
    if (manualResult) return manualResult;
    if (!cleanChannelId) {
      throw new Error('Video has ended or has no active Live Chat right now.');
    }
  }

  let activeVideoId = '';
  if (cleanChannelId) {
    // 1. Try 0-quota public /live page using STRICT canonical URL only (never grabs old videos)
    try {
      const liveRes = await fetch(
        `https://www.youtube.com/channel/${encodeURIComponent(cleanChannelId)}/live`,
        {
          headers: {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept-Language': 'en-US,en;q=0.9',
            Cookie: 'CONSENT=YES+cb; SOCS=CAI',
          },
        }
      );
      const html = await liveRes.text();
      const hasLiveFlag =
        html.includes('"isLive":true') ||
        html.includes('"isLiveNow":true') ||
        html.includes('"hlsManifestUrl"');
      const m = html.match(
        /<link rel="canonical" href="https:\/\/www\.youtube\.com\/watch\?v=([a-zA-Z0-9_-]{11})"/
      );
      if (hasLiveFlag && m) activeVideoId = m[1];
    } catch {}

    // 2. Fallback to official YouTube Search API (max once every 10 minutes)
    if (!activeVideoId) {
      const now = Date.now();
      if (now - lastYtSearchAt < 10 * 60 * 1000) {
        throw new Error('Channel offline (next API check in a few mins).');
      }
      lastYtSearchAt = now;
      const searchUrl =
        'https://www.googleapis.com/youtube/v3/search?part=id&eventType=live&type=video' +
        `&channelId=${encodeURIComponent(cleanChannelId)}` +
        `&key=${encodeURIComponent(apiKey.trim())}`;
      const sRes = await fetch(searchUrl);
      const sData = await sRes.json();
      if (!sRes.ok) throw new Error(sData.error?.message || `YouTube Search HTTP ${sRes.status}`);
      activeVideoId = sData.items?.[0]?.id?.videoId || '';
      if (!activeVideoId) throw new Error('Channel is offline right now.');
    }
  }

  if (!activeVideoId) throw new Error('Enter a YouTube Live Video ID or Channel ID.');

  const result = await fetchLiveChatForVideo(activeVideoId, apiKey);
  if (!result) throw new Error('Channel is offline (no active Live Chat).');
  return result;
}

async function pollYouTubeOnce(liveChatId, isFirstPoll = false) {
  if (!config.platforms.youtube.enabled) return;

  try {
    const { apiKey, pollIntervalSec } = config.platforms.youtube;
    let url =
      'https://www.googleapis.com/youtube/v3/liveChat/messages?part=snippet,authorDetails' +
      `&liveChatId=${encodeURIComponent(liveChatId)}` +
      `&key=${encodeURIComponent(apiKey.trim())}`;
    if (ytNextPageToken) {
      url += `&pageToken=${encodeURIComponent(ytNextPageToken)}`;
    }

    const res = await fetch(url);
    const data = await res.json();
    if (!res.ok) throw new Error(data.error?.message || `HTTP ${res.status}`);

    ytNextPageToken = data.nextPageToken || ytNextPageToken;
    const items = data.items || [];

    for (const item of items) {
      if (ytSeenIds.has(item.id)) continue;
      ytSeenIds.add(item.id);
      if (ytSeenIds.size > 2000) {
        const first = ytSeenIds.values().next().value;
        ytSeenIds.delete(first);
      }

      if (isFirstPoll) continue;

      const snippet = item.snippet || {};
      const author = item.authorDetails?.displayName || 'YouTube Viewer';
      const type = snippet.type;

      if (type === 'superChatEvent' && snippet.superChatDetails) {
        const sc = snippet.superChatDetails;
        await dispatchAlert({
          platform: 'youtube',
          type: 'superchat',
          user: author,
          amountDisplay: sc.amountDisplayString || '',
          amountNumeric: Number(sc.amountMicros || 0) / 1e6,
          message: sc.userComment || '',
        });
      } else if (type === 'superStickerEvent' && snippet.superStickerDetails) {
        const st = snippet.superStickerDetails;
        await dispatchAlert({
          platform: 'youtube',
          type: 'supersticker',
          user: author,
          amountDisplay: st.amountDisplayString || '',
          amountNumeric: Number(st.amountMicros || 0) / 1e6,
          message: st.superStickerMetadata?.altText || 'Super Sticker!',
        });
      } else if (type === 'newSponsorEvent' || type === 'memberMilestoneChatEvent') {
        const details = snippet.newSponsorDetails || snippet.memberMilestoneChatDetails || {};
        await dispatchAlert({
          platform: 'youtube',
          type: 'membership',
          user: author,
          amountDisplay: details.memberLevelName || 'Member',
          message: details.userComment || '',
        });
      } else if (type === 'membershipGiftingEvent' && snippet.membershipGiftingDetails) {
        const g = snippet.membershipGiftingDetails;
        await dispatchAlert({
          platform: 'youtube',
          type: 'giftedsub',
          user: author,
          count: g.giftMembershipsCount || 1,
          amountDisplay: `${g.giftMembershipsCount || 1} Gifted Memberships`,
          message: '',
        });
      } else if (type === 'giftEvent' && (snippet.giftDetails || snippet.giftEventDetails)) {
        const g = snippet.giftDetails || snippet.giftEventDetails;
        const giftName = g.giftName || g.altText || 'Gift';
        const combo = Number(g.comboCount) || 1;
        const jewels = Number(g.jewelsAmount) || 0;
        const giftLabel = combo > 1 ? `${combo}x ${giftName} gifts` : `a ${giftName} gift`;
        const jewelNote = jewels > 0 ? `${jewels} Jewels` : '';
        await dispatchAlert({
          platform: 'youtube',
          type: 'gift',
          user: author,
          count: combo,
          amountDisplay: giftLabel,
          amountNumeric: jewels,
          giftName,
          message: jewelNote,
          thumbnailUrl: g.giftUrl || '',
        });
      }
    }

    // Detect stream end immediately via YouTube's offlineAt flag
    if (data.offlineAt) {
      console.log('[YouTube] Stream ended (offlineAt detected). Finalizing & leaving VC...');
      await finalizeCurrentSession('auto', true).catch(() => {});
      setTimeout(() => leaveVoiceChannel(), 4000);
      runtime.connectors.youtube = { status: 'offline', detail: 'Stream ended (summary + CSV posted). Waiting for next live...', liveChatId: null };
      ytTimer = setTimeout(() => startYouTubeConnector(false), 60000);
      return;
    }

    const suggestedMs = Number(data.pollingIntervalMillis) || 6000;
    const minMs = Math.max(4000, (Number(pollIntervalSec) || 8) * 1000);
    const delay = Math.max(suggestedMs, minMs);

    ytTimer = setTimeout(() => pollYouTubeOnce(liveChatId, false), delay);
  } catch (err) {
    console.error('[YouTube] Poll error:', err.message);
    const msg = String(err.message || '').toLowerCase();
    if (msg.includes('no longer live') || msg.includes('ended') || msg.includes('403') || msg.includes('404')) {
      console.log('[YouTube] Live chat closed. Auto-saving CSV to Discord & leaving VC...');
      await finalizeCurrentSession('auto', true).catch(() => {});
      setTimeout(() => leaveVoiceChannel(), 4000);
      runtime.connectors.youtube = { status: 'offline', detail: 'Stream ended (summary + CSV posted). Waiting for next live...', liveChatId: null };
      ytTimer = setTimeout(() => startYouTubeConnector(false), 60000);
      return;
    }
    runtime.connectors.youtube = {
      status: 'error',
      detail: err.message,
      liveChatId,
    };
    ytTimer = setTimeout(() => startYouTubeConnector(false), 60000);
  }
}

async function startYouTubeConnector(forceImmediateSearch = false) {
  stopYouTubeConnector();
  if (forceImmediateSearch) lastYtSearchAt = 0;

  if (!config.platforms.youtube.enabled || !config.platforms.youtube.apiKey) {
    runtime.connectors.youtube = { status: 'offline', detail: 'Disabled or missing API key', liveChatId: null };
    return;
  }

  runtime.connectors.youtube = { status: 'connecting', detail: 'Checking if channel is live...', liveChatId: null };
  try {
    const { liveChatId, title } = await resolveYouTubeLiveChatId();
    runtime.connectors.youtube = {
      status: 'connected',
      detail: `Listening to: ${title.slice(0, 48)}`,
      liveChatId,
    };
    if (sessionStore.current.title === 'Live Stream Session' || sessionStore.current.items.length === 0) {
      sessionStore.current.title = title.slice(0, 80);
      saveSessions();
    }
    console.log('[YouTube] Connected to liveChatId:', liveChatId);
    if (config.discord.enableVoiceTTS && config.discord.guildId && config.discord.voiceChannelId && !currentVoiceConnection) {
      connectToVoiceChannel(config.discord.guildId, config.discord.voiceChannelId).catch((err) => {
        console.warn('[Voice] Auto-join on live start failed:', err.message);
      });
    }
    pollYouTubeOnce(liveChatId, true);
  } catch (err) {
    const isOfflineMsg = err.message.toLowerCase().includes('offline');
    runtime.connectors.youtube = {
      status: isOfflineMsg ? 'offline' : 'error',
      detail: err.message,
      liveChatId: null,
    };
    ytTimer = setTimeout(() => startYouTubeConnector(false), 60000);
  }
}

// ============================================================================
// 6. PLATFORM CONNECTOR B: STREAMELEMENTS REALTIME SOCKET
// ============================================================================
let seSocket = null;

function stopStreamElementsConnector() {
  if (seSocket) {
    try {
      seSocket.disconnect();
    } catch {}
    seSocket = null;
  }
  runtime.connectors.streamelements = { status: 'offline', detail: 'Disconnected' };
}

function startStreamElementsConnector() {
  stopStreamElementsConnector();
  const { enabled, jwtToken } = config.platforms.streamelements;
  if (!enabled || !jwtToken) {
    runtime.connectors.streamelements = { status: 'offline', detail: 'Disabled or missing JWT token' };
    return;
  }

  runtime.connectors.streamelements = { status: 'connecting', detail: 'Connecting to StreamElements...' };

  seSocket = ioClient('https://realtime.streamelements.com', {
    transports: ['websocket'],
    reconnection: true,
    reconnectionDelay: 5000,
  });

  seSocket.on('connect', () => {
    seSocket.emit('authenticate', { method: 'jwt', token: jwtToken.trim() });
  });

  seSocket.on('authenticated', (data) => {
    runtime.connectors.streamelements = {
      status: 'connected',
      detail: `Authenticated (Channel ${data?.channelId || 'OK'})`,
    };
    console.log('[StreamElements] Authenticated successfully');
  });

  seSocket.on('unauthorized', (err) => {
    runtime.connectors.streamelements = {
      status: 'error',
      detail: `Invalid JWT Token: ${err?.message || 'Unauthorized'}`,
    };
  });

  seSocket.on('disconnect', (reason) => {
    runtime.connectors.streamelements = { status: 'error', detail: `Disconnected (${reason})` };
  });

  const handleSeEvent = async (payload) => {
    if (!payload) return;
    const rawType = payload.type || payload.listener || '';
    const d = payload.data || payload.event || {};
    const user = d.displayName || d.username || d.name || 'Viewer';
    const currency = d.currency || 'INR';
    const amount = Number(d.amount) || 0;
    const amountDisplay = amount > 0 ? `${currency} ${amount}` : '';

    if (rawType.includes('tip')) {
      await dispatchAlert({
        platform: 'streamelements',
        type: 'tip',
        user,
        amountDisplay,
        amountNumeric: amount,
        message: d.message || '',
      });
    } else if (rawType.includes('superchat')) {
      await dispatchAlert({
        platform: 'streamelements',
        type: 'superchat',
        user,
        amountDisplay,
        amountNumeric: amount,
        message: d.message || '',
      });
    } else if (rawType.includes('sponsor') || rawType.includes('subscriber')) {
      const isGift = Boolean(d.gifted || d.bulkGifted || (d.amount && d.amount > 1));
      await dispatchAlert({
        platform: 'streamelements',
        type: isGift ? 'giftedsub' : 'membership',
        user,
        count: Number(d.amount) || 1,
        amountDisplay: isGift ? `${d.amount || 1} Gifted Subs` : d.tier || 'Member',
        message: d.message || '',
      });
    }
  };

  seSocket.on('event', handleSeEvent);
  seSocket.on('event:test', handleSeEvent);
}

// ============================================================================
// 7. PLATFORM CONNECTOR C: KICK PUSHER WEBSOCKET
// ============================================================================
let kickWs = null;
let kickReconnectTimer = null;
let kickPingTimer = null;

function stopKickConnector() {
  if (kickReconnectTimer) clearTimeout(kickReconnectTimer);
  if (kickPingTimer) clearInterval(kickPingTimer);
  kickReconnectTimer = null;
  kickPingTimer = null;
  if (kickWs) {
    try {
      kickWs.terminate();
    } catch {}
    kickWs = null;
  }
  runtime.connectors.kick = { status: 'offline', detail: 'Disconnected', chatroomId: null };
}

async function resolveKickChatroomId() {
  const manualId = String(config.platforms.kick.chatroomId || '').trim();
  if (manualId && /^\d+$/.test(manualId)) return manualId;

  const slug = String(config.platforms.kick.channel || '').trim().toLowerCase();
  if (!slug) throw new Error('Enter a Kick Channel username or Chatroom ID.');

  const res = await fetch(`https://kick.com/api/v2/channels/${encodeURIComponent(slug)}`, {
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
      Accept: 'application/json',
    },
  });
  if (!res.ok) {
    throw new Error(
      `Kick API returned HTTP ${res.status}. Paste your numeric Kick Chatroom ID directly in the dashboard.`
    );
  }
  const data = await res.json();
  const chatroomId = data?.chatroom?.id;
  if (!chatroomId) throw new Error('Could not find chatroom ID for this Kick channel.');
  return String(chatroomId);
}

async function startKickConnector() {
  stopKickConnector();
  if (!config.platforms.kick.enabled) {
    runtime.connectors.kick = { status: 'offline', detail: 'Disabled', chatroomId: null };
    return;
  }

  runtime.connectors.kick = { status: 'connecting', detail: 'Resolving Kick chatroom...', chatroomId: null };
  let chatroomId = null;
  try {
    chatroomId = await resolveKickChatroomId();
  } catch (err) {
    runtime.connectors.kick = { status: 'error', detail: err.message, chatroomId: null };
    return;
  }

  const wsUrl =
    'wss://ws-us2.pusher.com/app/32cbd69e4b950bf97679?protocol=7&client=js&version=8.4.0-rc2&flash=false';

  kickWs = new WebSocket(wsUrl);

  kickWs.on('open', () => {
    kickWs.send(
      JSON.stringify({
        event: 'pusher:subscribe',
        data: { auth: '', channel: `chatrooms.${chatroomId}.v2` },
      })
    );
    runtime.connectors.kick = {
      status: 'connected',
      detail: `Listening to Kick chatroom #${chatroomId}`,
      chatroomId,
    };
    console.log('[Kick] Connected to chatroom:', chatroomId);

    kickPingTimer = setInterval(() => {
      if (kickWs && kickWs.readyState === WebSocket.OPEN) {
        kickWs.send(JSON.stringify({ event: 'pusher:ping', data: {} }));
      }
    }, 30000);
  });

  kickWs.on('message', async (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      const evt = msg.event || '';
      const data = typeof msg.data === 'string' ? JSON.parse(msg.data) : msg.data || {};

      if (evt === 'App\\Events\\SubscriptionEvent') {
        await dispatchAlert({
          platform: 'kick',
          type: 'subscription',
          user: data.username || 'Kick Viewer',
          amountDisplay: data.months ? `${data.months} Month Sub` : 'New Sub',
          message: '',
        });
      } else if (evt === 'App\\Events\\GiftedSubscriptionsEvent') {
        const count = Array.isArray(data.gifted_usernames) ? data.gifted_usernames.length : 1;
        await dispatchAlert({
          platform: 'kick',
          type: 'giftedsub',
          user: data.gifter_username || 'Kick Gifter',
          count,
          amountDisplay: `${count} Gifted Subs`,
          message: '',
        });
      } else if (evt.toLowerCase().includes('kicksgifted') || evt.toLowerCase().includes('tip')) {
        await dispatchAlert({
          platform: 'kick',
          type: 'tip',
          user: data.sender?.username || data.username || 'Kick Viewer',
          amountDisplay: data.gift?.amount ? `${data.gift.amount} Kicks` : 'Kick Gift',
          amountNumeric: Number(data.gift?.amount || data.amount || 0),
          message: data.message || '',
        });
      }
    } catch {}
  });

  kickWs.on('close', () => {
    if (kickPingTimer) clearInterval(kickPingTimer);
    runtime.connectors.kick = { status: 'error', detail: 'Socket closed, reconnecting...', chatroomId };
    if (config.platforms.kick.enabled) {
      kickReconnectTimer = setTimeout(() => startKickConnector(), 10000);
    }
  });

  kickWs.on('error', (err) => {
    runtime.connectors.kick = { status: 'error', detail: err.message, chatroomId };
  });
}

// ============================================================================
// 8. DISCORD BOT EVENTS & COMMANDS
// ============================================================================
async function safeReply(message, content) {
  try {
    await message.reply(content);
  } catch {
    try {
      await message.channel.send(content);
    } catch {}
  }
}

client.once(Events.ClientReady, async () => {
  console.log(`[Discord] Logged in as ${client.user.tag}`);
  client.user.setActivity(config.bot.statusText || 'Super Chats & Alerts', {
    type: ActivityType.Listening,
  });

  // Bot stays out of VC while offline and auto-joins as soon as a livestream starts

  if (config.platforms.youtube.enabled) startYouTubeConnector(true);
  if (config.platforms.streamelements.enabled) startStreamElementsConnector();
  if (config.platforms.kick.enabled) startKickConnector();
});

client.on('messageCreate', async (message) => {
  if (message.author.bot || !message.guild) return;
  const prefix = config.bot.prefix || '!';
  if (!message.content.startsWith(prefix)) return;

  const isAdmin =
    message.guild.ownerId === message.author.id ||
    message.member?.permissions?.has(PermissionsBitField.Flags.Administrator) ||
    message.member?.permissions?.has(PermissionsBitField.Flags.ManageGuild);

  const args = message.content.slice(prefix.length).trim().split(/\s+/);
  const cmd = (args.shift() || '').toLowerCase();

  if (!['join', 'leave', 'testalert', 'skip', 'clearqueue', 'status'].includes(cmd)) return;
  if (!isAdmin) {
    return safeReply(message, 'Only Server Admins can control the SuperChat TTS bot.');
  }

  if (cmd === 'join') {
    const vc = message.member?.voice?.channel;
    if (!vc) return safeReply(message, 'Join a Voice Channel first, then run `!join`.');
    try {
      await connectToVoiceChannel(message.guild.id, vc.id);
      if (!config.discord.textChannelId) {
        config.discord.textChannelId = message.channel.id;
        saveConfig();
      }
      return safeReply(message, `Joined **${vc.name}**! Super Chat alerts will now play here.`);
    } catch (err) {
      return safeReply(message, `Could not join VC: ${err.message}`);
    }
  }

  if (cmd === 'leave') {
    leaveVoiceChannel();
    return safeReply(message, 'Left the Voice Channel.');
  }

  if (cmd === 'skip') {
    audioPlayer.stop(true);
    return safeReply(message, 'Skipped the current TTS alert.');
  }

  if (cmd === 'clearqueue') {
    runtime.queue = [];
    audioPlayer.stop(true);
    return safeReply(message, 'Cleared the alert audio queue.');
  }

  if (cmd === 'testalert') {
    const customMsg = args.join(' ') || 'Bhai OP gameplay! Next match custom room banao!';
    await dispatchAlert({
      platform: 'test',
      type: 'superchat',
      user: message.author.username,
      amountDisplay: '₹500',
      amountNumeric: 500,
      message: customMsg,
    });
    return safeReply(message, 'Test Super Chat alert queued!');
  }

  if (cmd === 'status') {
    const vcState = currentVoiceConnection ? 'Connected' : 'Not in VC';
    return safeReply(
      message,
      `**SuperChat TTS Status**\n` +
        `• Voice: **${vcState}** | Queue: **${runtime.queue.length}**\n` +
        `• YouTube: **${runtime.connectors.youtube.status}** (${runtime.connectors.youtube.detail})\n` +
        `• StreamElements: **${runtime.connectors.streamelements.status}**\n` +
        `• Kick: **${runtime.connectors.kick.status}**`
    );
  }
});

// ============================================================================
// 9. EXPRESS WEB SERVER & PROFESSIONAL DASHBOARD API
// ============================================================================
const app = express();
app.use(express.json({ limit: '1mb' }));

app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    botReady: Boolean(client.isReady()),
    uptimeSec: Math.floor((Date.now() - runtime.startedAt) / 1000),
    queue: runtime.queue.length,
  });
});

app.get('/', (_req, res) => {
  res.sendFile(path.join(__dirname, 'dashboard.html'));
});

app.get('/sfx/:name', (req, res) => {
  const safe = ['fanfare', 'chime', 'coin', 'neon'].includes(req.params.name) ? req.params.name : null;
  if (!safe) return res.status(404).end();
  res.sendFile(path.join(SFX_DIR, `${safe}.wav`));
});

function requireAuth(req, res, next) {
  const token = req.headers['x-dashboard-pass'] || req.query.pass || '';
  if (token !== DASHBOARD_PASSWORD) {
    return res.status(401).json({ error: 'Unauthorized. Invalid dashboard password.' });
  }
  next();
}

app.post('/api/login', (req, res) => {
  const { password } = req.body || {};
  if (password === DASHBOARD_PASSWORD) {
    return res.json({ ok: true });
  }
  return res.status(401).json({ error: 'Incorrect password.' });
});

app.get('/api/state', requireAuth, (_req, res) => {
  const guilds = client.isReady()
    ? client.guilds.cache.map((g) => ({
        id: g.id,
        name: g.name,
        icon: g.iconURL({ size: 64 }),
        voiceChannels: g.channels.cache
          .filter((c) => c.type === ChannelType.GuildVoice || c.type === ChannelType.GuildStageVoice)
          .map((c) => ({ id: c.id, name: c.name })),
        textChannels: g.channels.cache
          .filter((c) => c.type === ChannelType.GuildText || c.type === ChannelType.GuildAnnouncement)
          .map((c) => ({ id: c.id, name: c.name })),
      }))
    : [];

  let connectedVcName = null;
  if (currentVoiceConnection && config.discord.guildId && config.discord.voiceChannelId) {
    const g = client.guilds.cache.get(config.discord.guildId);
    const ch = g?.channels.cache.get(config.discord.voiceChannelId);
    connectedVcName = ch ? `${g.name} / #${ch.name}` : 'Connected';
  }

  res.json({
    bot: {
      ready: Boolean(client.isReady()),
      tag: client.user?.tag || 'Offline',
      avatar: client.user?.displayAvatarURL({ size: 128 }) || '',
      uptimeSec: Math.floor((Date.now() - runtime.startedAt) / 1000),
      connectedVC: Boolean(currentVoiceConnection),
      connectedVcName,
    },
    stats: {
      totalAlerts: runtime.totalAlerts,
      byPlatform: runtime.totalByPlatform,
      queueLength: runtime.queue.length,
      isPlaying: runtime.isPlaying,
      isPaused: runtime.isPaused,
      currentAlert: runtime.currentAlert,
    },
    connectors: runtime.connectors,
    config,
    webhookSecret: WEBHOOK_SECRET,
    guilds,
    history: runtime.history,
    queue: runtime.queue,
    currentSession: {
      ...sessionStore.current,
      summary: calculateSessionSummary(sessionStore.current),
    },
    savedSessions: sessionStore.saved,
  });
});

app.post('/api/config', requireAuth, (req, res) => {
  const incoming = req.body || {};
  config = deepMerge(config, incoming);
  saveConfig();

  if (client.isReady() && config.bot.statusText) {
    client.user.setActivity(config.bot.statusText, { type: ActivityType.Listening });
  }
  res.json({ ok: true, config });
});

app.post('/api/voice/join', requireAuth, async (req, res) => {
  try {
    const guildId = req.body.guildId || config.discord.guildId;
    const voiceChannelId = req.body.voiceChannelId || config.discord.voiceChannelId;
    const info = await connectToVoiceChannel(guildId, voiceChannelId);
    res.json({ ok: true, ...info });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.post('/api/voice/leave', requireAuth, (_req, res) => {
  leaveVoiceChannel();
  res.json({ ok: true });
});

app.post('/api/queue/skip', requireAuth, (_req, res) => {
  audioPlayer.stop(true);
  res.json({ ok: true });
});

app.post('/api/queue/pause', requireAuth, (_req, res) => {
  runtime.isPaused = !runtime.isPaused;
  if (runtime.isPaused) {
    audioPlayer.pause();
  } else {
    audioPlayer.unpause();
    processAudioQueue();
  }
  res.json({ ok: true, isPaused: runtime.isPaused });
});

app.post('/api/queue/clear', requireAuth, (_req, res) => {
  runtime.queue = [];
  audioPlayer.stop(true);
  res.json({ ok: true });
});

app.post('/api/test-alert', requireAuth, async (req, res) => {
  const { platform, type, user, amountDisplay, amountNumeric, count, message } = req.body || {};
  const result = await dispatchAlert({
    platform: platform || 'youtube',
    type: type || 'superchat',
    user: user || 'Siscalling Fan',
    amountDisplay: amountDisplay || '₹500',
    amountNumeric: Number(amountNumeric) || 500,
    count: Number(count) || 1,
    message: message || 'OP gameplay bhai! Shoutout de do!',
  });
  res.json({ ok: true, result });
});

app.post('/api/connectors/:name/reconnect', requireAuth, async (req, res) => {
  const name = req.params.name;
  if (name === 'youtube') {
    await startYouTubeConnector(true);
  } else if (name === 'streamelements') {
    startStreamElementsConnector();
  } else if (name === 'kick') {
    await startKickConnector();
  } else {
    return res.status(400).json({ error: 'Unknown connector' });
  }
  res.json({ ok: true, status: runtime.connectors[name] });
});


app.get('/api/sessions', requireAuth, (_req, res) => {
  res.json({
    current: {
      ...sessionStore.current,
      summary: calculateSessionSummary(sessionStore.current),
    },
    saved: sessionStore.saved,
  });
});

app.post('/api/sessions/finalize', requireAuth, async (req, res) => {
  const postToDiscord = req.body?.postToDiscord !== false;
  if (req.body?.title) {
    sessionStore.current.title = String(req.body.title).slice(0, 80);
  }
  const saved = await finalizeCurrentSession('manual', postToDiscord);
  res.json({ ok: true, saved });
});

app.get('/api/sessions/:id/csv', requireAuth, (req, res) => {
  const id = req.params.id;
  const session =
    id === 'current'
      ? sessionStore.current
      : sessionStore.saved.find((s) => s.id === id);
  if (!session) return res.status(404).json({ error: 'Session not found' });

  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="stream-${id.slice(0, 8)}.csv"`);
  res.send(buildSessionCsv(session));
});

app.post('/api/webhook', async (req, res) => {
  const secret = req.headers['x-webhook-secret'] || req.query.secret || '';
  if (secret !== WEBHOOK_SECRET) {
    return res.status(401).json({ error: 'Invalid webhook secret' });
  }
  const { platform, type, user, amountDisplay, amountNumeric, count, message } = req.body || {};
  const result = await dispatchAlert({
    platform: platform || 'webhook',
    type: type || 'tip',
    user: user || 'Supporter',
    amountDisplay: amountDisplay || '',
    amountNumeric: Number(amountNumeric) || 0,
    count: Number(count) || 1,
    message: message || '',
  });
  res.json({ ok: true, result });
});

app.listen(PORT, () => {
  console.log(`[Dashboard] Web server listening on port ${PORT}`);
});

if (!DISCORD_TOKEN) {
  console.error('[Discord] Missing DISCORD_TOKEN environment variable! Dashboard is still running.');
} else {
  client.login(DISCORD_TOKEN).catch((err) => {
    console.error('[Discord] Login failed:', err.message);
  });
}

process.on('unhandledRejection', (err) => {
  console.error('[Process] Unhandled rejection:', err?.message || err);
});
process.on('uncaughtException', (err) => {
  console.error('[Process] Uncaught exception:', err?.message || err);
});
