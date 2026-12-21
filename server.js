const express = require('express');
const multer = require('multer');
const sharp = require('sharp');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');

const app = express();
app.use(express.urlencoded({ extended: false }));

// DATA_DIR can point at a Railway volume so accounts, schedules, queues and links survive redeploys
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const UPLOADS = path.join(DATA, 'uploads');
const TMP = path.join(DATA, 'tmp');
[DATA, UPLOADS, TMP].forEach((d) => fs.mkdirSync(d, { recursive: true }));

// Save a file safely: write a temporary copy first, then swap it in. If the disk is full the old file stays intact.
function writeFileSafe(file, text) {
  const tmp = file + '.tmp';
  try {
    fs.writeFileSync(tmp, text);
    try {
      if (fs.existsSync(file)) fs.copyFileSync(file, file + '.bak'); // a spare copy of the last good version
    } catch (e) {
      /* the spare copy is optional */
    }
    fs.renameSync(tmp, file);
  } catch (e) {
    try {
      fs.unlinkSync(tmp);
    } catch (e2) {
      /* nothing to remove */
    }
    throw e;
  }
}
// Read a saved file; if it is damaged, fall back to the spare copy
function readSafe(file, parse) {
  for (const f of [file, file + '.bak']) {
    try {
      return parse(fs.readFileSync(f, 'utf8'));
    } catch (e) {
      /* try the next one */
    }
  }
  throw new Error('unreadable: ' + file);
}
app.use('/uploads', express.static(UPLOADS));

const upload = multer({
  storage: multer.diskStorage({
    destination: TMP,
    filename: (req, file, cb) => cb(null, crypto.randomBytes(10).toString('hex')),
  }),
  limits: { fileSize: 300 * 1024 * 1024 },
});

// Settings come from environment variables (set them on your host, never in this file)
const PASSWORD = process.env.APP_PASSWORD;
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/$/, '');
const META_APP_ID = process.env.META_APP_ID;
const META_APP_SECRET = process.env.META_APP_SECRET;
const IG_CONFIG_ID = process.env.IG_CONFIG_ID;
const DRIVE_API_KEY = process.env.DRIVE_API_KEY;
const GRAPH_VERSION = 'v21.0';
const API = 'https://graph.facebook.com/' + GRAPH_VERSION;
const MAX_VIDEO_BYTES = 300 * 1024 * 1024;

let ENV_ACCOUNTS = [];
try {
  ENV_ACCOUNTS = JSON.parse(process.env.ACCOUNTS || '[]');
} catch (e) {
  console.error('ACCOUNTS is not valid JSON');
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const authed = (pw) => Boolean(PASSWORD) && pw === PASSWORD;

// ---------- channels (each has its own accounts, queue, links and scheduled posts) ----------
const CHANNELS_FILE = path.join(DATA, 'channels.json');
let channels = [{ id: 'main', name: 'Main' }];
try {
  const saved = readSafe(CHANNELS_FILE, JSON.parse);
  if (Array.isArray(saved) && saved.length) channels = saved;
} catch (e) {
  /* first run */
}
if (!channels.some((c) => c.id === 'main')) channels.unshift({ id: 'main', name: 'Main' });
function saveChannels() {
  try {
    writeFileSafe(CHANNELS_FILE, JSON.stringify(channels));
  } catch (e) {
    console.error('Could not save channels');
  }
}
function getChannel(req, res) {
  const id = String(req.body.channel || 'main');
  const c = channels.find((x) => x.id === id);
  if (!c) {
    res.status(400).json({ error: 'Unknown channel' });
    return null;
  }
  return c;
}

// ---------- connected accounts (tokens are encrypted on disk) ----------
const KEY = crypto.createHash('sha256').update('postonce:' + (META_APP_SECRET || '')).digest();
const ACCOUNTS_FILE = path.join(DATA, 'accounts.enc');

function encrypt(text) {
  const iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv('aes-256-gcm', KEY, iv);
  const enc = Buffer.concat([c.update(text, 'utf8'), c.final()]);
  return Buffer.concat([iv, c.getAuthTag(), enc]).toString('base64');
}
function decrypt(b64) {
  const buf = Buffer.from(b64, 'base64');
  const d = crypto.createDecipheriv('aes-256-gcm', KEY, buf.subarray(0, 12));
  d.setAuthTag(buf.subarray(12, 28));
  return Buffer.concat([d.update(buf.subarray(28)), d.final()]).toString('utf8');
}

let connected = [];
try {
  if (META_APP_SECRET && fs.existsSync(ACCOUNTS_FILE)) {
    connected = readSafe(ACCOUNTS_FILE, (t) => JSON.parse(decrypt(t)));
  }
} catch (e) {
  console.error('Could not read saved accounts');
}
function saveConnected() {
  if (!META_APP_SECRET) return;
  try {
    writeFileSafe(ACCOUNTS_FILE, encrypt(JSON.stringify(connected)));
  } catch (e) {
    console.error('Could not save accounts');
  }
}
// Accounts without a channel belong to "main". A connected account overrides one with the same id in ACCOUNTS.
function getAccounts(channelId) {
  const map = new Map();
  ENV_ACCOUNTS.forEach((a) => map.set(String(a.id), { ...a, id: String(a.id), channel: a.channel || 'main', source: 'env' }));
  connected.forEach((a) => map.set(String(a.id), { ...a, channel: a.channel || 'main', source: 'connected' }));
  const all = [...map.values()];
  return channelId ? all.filter((a) => a.channel === channelId) : all;
}

// Add the accounts returned by an Instagram login to one channel.
// Accounts that already exist stay in their own channel (only their token is refreshed), so nothing is moved by accident.
function applyConnectedAccounts(list, token, channelId) {
  const known = new Map(getAccounts().map((a) => [a.id, a]));
  const chanName = (id) => (channels.find((c) => c.id === id) || { name: 'another channel' }).name;
  let added = 0;
  const existing = [];
  list.forEach((a) => {
    const id = String(a.id);
    const name = a.username || id;
    const ex = known.get(id);
    if (!ex) {
      connected.push({ id, name, token, channel: channelId });
      known.set(id, { id, name, channel: channelId });
      added++;
      return;
    }
    existing.push({ name: ex.name || name, channelId: ex.channel, channelName: chanName(ex.channel) });
    const i = connected.findIndex((c) => String(c.id) === id);
    if (i >= 0) connected[i] = { ...connected[i], token }; // refresh the token, keep its channel
  });
  return { added, existing };
}
// ---------- posts (link and views of every post, per channel) ----------
// The dashboard shows a post for 5 days. The record is kept after that for the all-time top 3 and total views.
const SHOW_MS = 5 * 24 * 60 * 60 * 1000;
const MEDIA_FILE = path.join(DATA, 'media.json');
let media = [];
try {
  media = readSafe(MEDIA_FILE, JSON.parse);
} catch (e) {
  /* first run */
}
try {
  // bring over posts (and their "posted" marks) from the old links list, once
  const oldFile = path.join(DATA, 'links.json');
  const byId = new Map(media.map((m) => [m.id, m]));
  readSafe(oldFile, JSON.parse).forEach((l) => {
    const m = byId.get(l.id);
    if (m) Object.assign(m, { submitted: l.submitted, link: l.link || m.link });
    else media.push(l);
  });
  media.sort((a, b) => String(a.at).localeCompare(String(b.at)));
  writeFileSafe(MEDIA_FILE, JSON.stringify(media));
  fs.renameSync(oldFile, oldFile + '.old');
} catch (e) {
  /* nothing to bring over */
}
function saveMedia() {
  if (media.length > 20000) {
    // drop the least viewed of the oldest posts, so top videos are never lost
    const drop = new Set(media.slice(0, 10000).sort((a, b) => (a.views || 0) - (b.views || 0)).slice(0, media.length - 20000));
    media = media.filter((m) => !drop.has(m));
  }
  try {
    writeFileSafe(MEDIA_FILE, JSON.stringify(media));
  } catch (e) {
    console.error('Could not save posts');
  }
}
function addLink(entry) {
  media.push({ id: crypto.randomBytes(6).toString('hex'), submitted: false, at: new Date().toISOString(), ...entry });
  saveMedia();
}

// ---------- jobs (immediate and scheduled) ----------
const jobs = new Map();
const JOBS_FILE = path.join(DATA, 'jobs.json');

function saveScheduled() {
  const list = [];
  for (const j of jobs.values()) {
    if (j.status === 'scheduled') {
      list.push({ id: j.id, name: j.name, isVideo: j.isVideo, caption: j.caption, runAt: j.runAt, channel: j.channel });
    }
  }
  try {
    writeFileSafe(JOBS_FILE, JSON.stringify(list));
  } catch (e) {
    console.error('Could not save scheduled posts');
  }
}

function loadScheduled() {
  try {
    const list = readSafe(JOBS_FILE, JSON.parse);
    for (const s of list) {
      if (fs.existsSync(path.join(UPLOADS, s.name))) {
        jobs.set(s.id, { ...s, channel: s.channel || 'main', status: 'scheduled', done: false, results: [], note: 'Scheduled' });
      }
    }
  } catch (e) {
    /* no saved jobs yet */
  }
}
loadScheduled();

// ---------- Instagram API ----------
async function igPost(endpoint, params) {
  const r = await fetch(API + endpoint, { method: 'POST', body: new URLSearchParams(params) });
  const j = await r.json();
  if (!r.ok || j.error) throw new Error((j.error && j.error.message) || 'Instagram API error');
  return j;
}

async function waitUntilReady(containerId, token, tries, delay) {
  for (let i = 0; i < tries; i++) {
    const r = await fetch(`${API}/${containerId}?fields=status_code&access_token=${encodeURIComponent(token)}`);
    const j = await r.json();
    if (j.status_code === 'FINISHED') return;
    if (j.status_code === 'ERROR' || j.status_code === 'EXPIRED') {
      throw new Error('Instagram could not process the file. Use an MP4 (H.264 video, AAC audio) for videos.');
    }
    await sleep(delay);
  }
  throw new Error('Timed out waiting for Instagram to process the file');
}

async function getPermalink(mediaId, token) {
  try {
    const r = await fetch(`${API}/${mediaId}?fields=permalink&access_token=${encodeURIComponent(token)}`);
    const j = await r.json();
    return j.permalink || null;
  } catch (e) {
    return null;
  }
}

async function postToAccount(acc, mediaUrl, caption, isVideo) {
  const params = isVideo
    ? { media_type: 'REELS', video_url: mediaUrl, caption, share_to_feed: 'true', access_token: acc.token }
    : { image_url: mediaUrl, caption, access_token: acc.token };
  const container = await igPost(`/${acc.id}/media`, params);
  await waitUntilReady(container.id, acc.token, isVideo ? 60 : 15, isVideo ? 5000 : 2000);
  const published = await igPost(`/${acc.id}/media_publish`, {
    creation_id: container.id,
    access_token: acc.token,
  });
  const link = await getPermalink(published.id, acc.token);
  return { link, mediaId: published.id };
}

async function prepareMedia(file, isVideo) {
  if (isVideo) {
    const ext = path.extname(file.originalname).toLowerCase() === '.mov' ? '.mov' : '.mp4';
    const name = crypto.randomBytes(8).toString('hex') + ext;
    fs.renameSync(file.path, path.join(UPLOADS, name));
    return name;
  }
  const name = crypto.randomBytes(8).toString('hex') + '.jpg';
  try {
    await sharp(file.path).rotate().jpeg({ quality: 90 }).toFile(path.join(UPLOADS, name));
  } catch (e) {
    fs.unlink(file.path, () => {});
    throw new Error('That file is not a valid image');
  }
  fs.unlink(file.path, () => {});
  return name;
}

async function execJob(job) {
  job.status = 'running';
  job.note = 'Starting...';
  saveScheduled();
  const mediaUrl = `${PUBLIC_URL}/uploads/${job.name}`;
  const accounts = getAccounts(job.channel);
  if (!accounts.length) job.error = 'No accounts in this channel';
  for (const acc of accounts) {
    job.note = 'Posting to ' + acc.name + '...';
    try {
      const r = await postToAccount(acc, mediaUrl, job.caption, job.isVideo);
      job.results.push({ account: acc.name, ok: true, link: r.link });
      addLink({
        channel: job.channel,
        account: acc.name,
        accountId: acc.id,
        kind: job.isVideo ? 'Reel' : 'Photo',
        link: r.link || '',
        mediaId: r.mediaId,
      });
    } catch (e) {
      job.results.push({ account: acc.name, ok: false, error: e.message });
    }
  }
  job.done = true;
  job.status = 'done';
  job.note = 'Finished';
  setTimeout(() => fs.unlink(path.join(UPLOADS, job.name), () => {}), 60 * 1000);
  setTimeout(() => jobs.delete(job.id), 2 * 60 * 60 * 1000);
}

function runSafely(job) {
  execJob(job).catch((e) => {
    job.done = true;
    job.status = 'done';
    job.error = e.message;
  });
}

// Check every 20 seconds for scheduled posts that are due
setInterval(() => {
  const now = Date.now();
  for (const job of jobs.values()) {
    if (job.status === 'scheduled' && job.runAt <= now) runSafely(job);
  }
}, 20000);

// ---------- daily video queues (one per channel, each with its own Google Drive folder) ----------
const QUEUES_FILE = path.join(DATA, 'queues.json');
const OLD_QUEUE_FILE = path.join(DATA, 'queue.json'); // single-queue version, migrated to "main"
const GAPS = [30, 60, 120, 240, 360]; // allowed minutes between videos when posting 2 or 3 a day
const defaultQueue = () => ({ enabled: false, folderId: '', time: '09:00', tz: 'UTC', caption: '', posted: [], lastRunDate: '', lastStatus: '', perDay: 1, gap: 120, cycleDate: '', cycleCount: 0, lastPostAt: 0, startToday: false });
let queues = {};
try {
  queues = readSafe(QUEUES_FILE, JSON.parse);
} catch (e) {
  try {
    queues = { main: { ...defaultQueue(), ...readSafe(OLD_QUEUE_FILE, JSON.parse) } };
  } catch (e2) {
    queues = {};
  }
}
function getQueue(cid) {
  if (!queues[cid]) queues[cid] = defaultQueue();
  const q = queues[cid];
  const d = defaultQueue();
  Object.keys(d).forEach((k) => {
    if (q[k] === undefined) q[k] = d[k];
  });
  // older versions tracked one post a day with lastRunDate; keep today's post from repeating after the update
  if (!q.cycleDate && q.lastRunDate) {
    q.cycleDate = q.lastRunDate;
    q.cycleCount = Math.max(q.cycleCount, 1);
  }
  return q;
}
function nextDateStr(d) {
  const t = new Date(d + 'T00:00:00Z');
  t.setUTCDate(t.getUTCDate() + 1);
  return t.toISOString().slice(0, 10);
}
function prevDate(d) {
  const t = new Date(d + 'T00:00:00Z');
  t.setUTCDate(t.getUTCDate() - 1);
  return t.toISOString().slice(0, 10);
}
function saveQueues() {
  try {
    writeFileSafe(QUEUES_FILE, JSON.stringify(queues));
  } catch (e) {
    console.error('Could not save queues');
  }
}

function extractFolderId(input) {
  const s = String(input || '').trim();
  const m = s.match(/folders\/([A-Za-z0-9_-]{10,})/) || s.match(/[?&]id=([A-Za-z0-9_-]{10,})/);
  if (m) return m[1];
  return /^[A-Za-z0-9_-]{10,}$/.test(s) ? s : '';
}

function nowIn(tz, at = Date.now()) {
  try {
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone: tz,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(new Date(at));
    const g = (t) => parts.find((p) => p.type === t).value;
    return { date: g('year') + '-' + g('month') + '-' + g('day'), time: g('hour') + ':' + g('minute') };
  } catch (e) {
    const d = new Date(at).toISOString();
    return { date: d.slice(0, 10), time: d.slice(11, 16) };
  }
}

function minutesOf(t) {
  return parseInt(t.slice(0, 2), 10) * 60 + parseInt(t.slice(3, 5), 10);
}
// "today", "tomorrow" or a date, in the queue's time zone
function dayWord(q, at, now) {
  const a = nowIn(q.tz, at);
  const n = nowIn(q.tz, now);
  if (a.date === n.date) return 'today';
  if (a.date === nextDateStr(n.date)) return 'tomorrow';
  return a.date;
}
// Describes when the next queue video goes out: state is off | due | waiting | next_day
function queueSchedule(q, now = Date.now()) {
  if (!q.enabled) return { state: 'off' };
  const n = nowIn(q.tz, now);
  const key = n.time >= q.time ? n.date : prevDate(n.date);
  const minuteStart = now - (now % 60000);
  const untilStart = (minutesOf(q.time) - minutesOf(n.time)) * 60000; // negative once today's start time has passed
  const DAY = 24 * 60 * 60 * 1000;
  const wrap = (state, nextAt, index) => ({
    state,
    nextAt,
    index,
    total: q.perDay,
    day: dayWord(q, nextAt, now),
    at: nowIn(q.tz, nextAt).time,
  });
  // today's videos were skipped or already finished before today's start time arrived
  if (q.cycleDate === n.date && n.time < q.time && q.cycleCount >= q.perDay) {
    return wrap('next_day', minuteStart + untilStart + DAY, 1);
  }
  if (q.cycleDate !== key) {
    if (n.time >= q.time) return { state: 'due', nextAt: now, index: 1, total: q.perDay };
    return wrap('waiting', minuteStart + untilStart, 1);
  }
  if (q.cycleCount < q.perDay) {
    const dueAt = q.cycleCount === 0 ? now : q.lastPostAt + q.gap * 60 * 1000;
    const index = q.cycleCount + 1;
    if (dueAt <= now) return { state: 'due', nextAt: now, index, total: q.perDay };
    return wrap('waiting', dueAt, index);
  }
  // all of this cycle's videos are done: the next cycle starts at the daily time
  const nextStart = n.time < q.time ? minuteStart + untilStart : minuteStart + untilStart + DAY;
  return wrap('next_day', nextStart, 1);
}

// After saving: if today's time has already passed and today's videos have not started,
// either start them now (when "Start today" is on) or wait for the next daily time.
function settleStart(q, now = Date.now()) {
  const n = nowIn(q.tz, now);
  const key = n.time >= q.time ? n.date : prevDate(n.date);
  if (!q.enabled || q.cycleDate === key || n.time < q.time) return false;
  if (q.startToday) return true;
  q.cycleDate = key;
  q.cycleCount = q.perDay;
  q.lastPostAt = now;
  return false;
}

// Skip the videos that are still waiting in the current day's cycle
function skipToday(q, now = Date.now()) {
  const n = nowIn(q.tz, now);
  const cur = n.time >= q.time ? n.date : prevDate(n.date);
  if (q.cycleDate === cur) {
    q.cycleCount = q.perDay;
  } else if (n.time >= q.time) {
    q.cycleDate = cur;
    q.cycleCount = q.perDay;
    q.lastPostAt = now;
  } else {
    q.cycleDate = n.date;
    q.cycleCount = q.perDay;
    q.lastPostAt = now;
  }
}

async function listDriveVideos(q) {
  if (!DRIVE_API_KEY) throw new Error('DRIVE_API_KEY is not set in Railway');
  if (!q.folderId) throw new Error('Add your Google Drive folder first');
  const params = new URLSearchParams({
    q: "'" + q.folderId + "' in parents and trashed=false and mimeType contains 'video/'",
    fields: 'files(id,name,mimeType,size)',
    orderBy: 'name',
    pageSize: '1000',
    key: DRIVE_API_KEY,
  });
  const r = await fetch('https://www.googleapis.com/drive/v3/files?' + params.toString());
  const j = await r.json();
  if (!r.ok || j.error) {
    throw new Error('Google Drive: ' + ((j.error && j.error.message) || 'could not read the folder'));
  }
  return j.files || [];
}

function videoState(q, f) {
  if (q.posted.some((p) => p.id === f.id)) return 'posted';
  if (f.mimeType !== 'video/mp4' && f.mimeType !== 'video/quicktime') return 'unsupported (use MP4)';
  if (Number(f.size || 0) > MAX_VIDEO_BYTES) return 'too large (max 300 MB)';
  return 'waiting';
}

function freeBytes() {
  try {
    const st = fs.statfsSync(DATA);
    return Number(st.bavail) * Number(st.bsize);
  } catch (e) {
    return null; // not supported here
  }
}
function freeMB() {
  const b = freeBytes();
  return b === null ? null : Math.round(b / 1048576);
}

// Remove leftover files. force=true (at startup) removes everything that no waiting or running post needs;
// otherwise only files older than 45 minutes (temporary upload files: 30 minutes).
function cleanupFiles(force) {
  const keep = new Set();
  for (const j of jobs.values()) {
    if (j.status === 'scheduled' || j.status === 'running') keep.add(j.name);
  }
  const now = Date.now();
  for (const [dir, maxAge] of [[UPLOADS, 45 * 60 * 1000], [TMP, 30 * 60 * 1000]]) {
    let names = [];
    try {
      names = fs.readdirSync(dir);
    } catch (e) {
      continue;
    }
    for (const n of names) {
      if (dir === UPLOADS && keep.has(n)) continue;
      const f = path.join(dir, n);
      try {
        const st = fs.statSync(f);
        if (st.isFile() && (force || now - st.mtimeMs > maxAge)) fs.unlinkSyn
