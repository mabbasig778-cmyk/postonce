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
// A post's link shows on the dashboard for 2 hours. Only the top 5 videos keep their link after that.
// Other posts keep just a tiny view count for 30 days, then it moves into the channel's running total.
const SHOW_MS = 2 * 60 * 60 * 1000;
const TOP_N = 5;
const TOTALS_FILE = path.join(DATA, 'totals.json');
let totals = {};
try {
  totals = readSafe(TOTALS_FILE, JSON.parse);
} catch (e) {
  /* none yet */
}
function saveTotals() {
  try {
    writeFileSafe(TOTALS_FILE, JSON.stringify(totals));
  } catch (e) {
    console.error('Could not save totals');
  }
}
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
        if (st.isFile() && (force || now - st.mtimeMs > maxAge)) fs.unlinkSync(f);
      } catch (e) {
        /* already gone */
      }
    }
  }
}

async function downloadDriveFile(f) {
  const ext = path.extname(f.name).toLowerCase() === '.mov' ? '.mov' : '.mp4';
  const name = crypto.randomBytes(8).toString('hex') + ext;
  const need = Number(f.size || 0);
  const margin = 25 * 1024 * 1024;
  let free = freeBytes();
  if (free !== null && need && free < need + margin) {
    cleanupFiles(false);
    free = freeBytes();
    if (free !== null && free < need + margin) {
      throw new Error('Not enough storage space on the Railway volume (' + Math.round(free / 1048576) + ' MB free, this video needs ' + Math.round(need / 1048576) + ' MB).');
    }
  }
  const r = await fetch(
    'https://www.googleapis.com/drive/v3/files/' + encodeURIComponent(f.id) + '?alt=media&key=' + encodeURIComponent(DRIVE_API_KEY)
  );
  if (!r.ok || !r.body) {
    throw new Error('Could not download "' + f.name + '" from Google Drive. Check the folder is shared with anyone who has the link.');
  }
  const file = path.join(UPLOADS, name);
  try {
    await pipeline(Readable.fromWeb(r.body), fs.createWriteStream(file));
  } catch (e) {
    fs.unlink(file, () => {}); // never leave a half-downloaded video behind
    if (e && e.code === 'ENOSPC') throw new Error('The storage volume is full. Old files are cleaned automatically; try again in a few minutes.');
    throw e;
  }
  return name;
}

async function runQueueOnce(cid) {
  const q = getQueue(cid);
  try {
    if (!getAccounts(cid).length) throw new Error('No Instagram accounts in this channel');
    if (!PUBLIC_URL) throw new Error('PUBLIC_URL is not set');
    const files = await listDriveVideos(q);
    const next = files.find((f) => videoState(q, f) === 'waiting');
    if (!next) {
      q.lastStatus = 'Queue is empty: every video has been posted.';
      saveQueues();
      return;
    }
    q.lastStatus = 'Posting "' + next.name + '"...';
    const name = await downloadDriveFile(next);
    const caption = (q.caption || '').replace(/\{name\}/g, next.name.replace(/\.[^.]+$/, ''));
    const job = {
      id: crypto.randomBytes(6).toString('hex'),
      name,
      isVideo: true,
      caption,
      channel: cid,
      runAt: Date.now(),
      status: 'running',
      done: false,
      results: [],
      note: 'Starting...',
    };
    jobs.set(job.id, job);
    await execJob(job);
    const ok = job.results.filter((r) => r.ok).length;
    if (ok > 0) {
      q.posted.push({ id: next.id, name: next.name, at: new Date().toISOString(), ok, total: job.results.length });
      q.lastStatus = 'Posted "' + next.name + '" to ' + ok + ' of ' + job.results.length + ' accounts.';
    } else {
      const why = (job.results[0] && job.results[0].error) || 'unknown error';
      q.lastStatus = 'Could not post "' + next.name + '": ' + why + ' It will be tried again next time.';
    }
    saveQueues();
  } catch (e) {
    q.lastStatus = 'Problem: ' + e.message;
    saveQueues();
  }
}

// Queue runs go one at a time, so two channels never download big videos together
let queueChain = Promise.resolve();
const queueBusy = new Set();
function enqueueRun(cid) {
  if (queueBusy.has(cid)) return false;
  queueBusy.add(cid);
  queueChain = queueChain
    .then(() => runQueueOnce(cid))
    .catch(() => {})
    .then(() => {
      queueBusy.delete(cid);
    });
  return true;
}

// Once a minute: for each channel with daily posting on, post up to "videos per day" videos.
// A daily cycle starts at the chosen time and keeps going until the next start time, so gaps can cross midnight.
setInterval(() => {
  for (const c of channels) {
    const q = getQueue(c.id);
    if (!q.enabled || queueBusy.has(c.id)) continue;
    const n = nowIn(q.tz);
    const key = n.time >= q.time ? n.date : prevDate(n.date);
    if (q.cycleDate !== key) {
      if (n.time < q.time) continue; // wait for the start time
      q.cycleDate = key;
      q.cycleCount = 0;
      q.lastPostAt = 0;
    }
    const due = q.cycleCount === 0 || Date.now() - q.lastPostAt >= q.gap * 60 * 1000;
    if (q.cycleCount < q.perDay && due) {
      q.cycleCount += 1;
      q.lastPostAt = Date.now();
      saveQueues();
      enqueueRun(c.id);
    }
  }
}, 60 * 1000);

// ---------- routes: channels ----------
app.post('/channels/list', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  res.json({
    items: channels.map((c) => ({ id: c.id, name: c.name, accounts: getAccounts(c.id).length })),
  });
});

app.post('/channels/add', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const name = String(req.body.name || '').trim().slice(0, 40);
  if (!name) return res.status(400).json({ error: 'Please give the channel a name' });
  if (channels.length >= 10) return res.status(400).json({ error: 'You can have up to 10 channels' });
  const channel = { id: crypto.randomBytes(4).toString('hex'), name };
  channels.push(channel);
  saveChannels();
  res.json({ ok: true, id: channel.id });
});

app.post('/channels/delete', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  if (c.id === 'main') return res.status(400).json({ error: 'The Main channel cannot be deleted' });
  if (getAccounts(c.id).length) {
    return res.status(400).json({ error: "Remove this channel's accounts first" });
  }
  for (const j of [...jobs.values()]) {
    if (j.channel === c.id && j.status === 'scheduled') {
      jobs.delete(j.id);
      fs.unlink(path.join(UPLOADS, j.name), () => {});
    }
  }
  saveScheduled();
  media = media.filter((m) => m.channel !== c.id);
  saveMedia();
  channels = channels.filter((x) => x.id !== c.id);
  delete queues[c.id];
  saveChannels();
  saveQueues();
  res.json({ ok: true });
});

// ---------- routes: posting ----------
app.post(
  '/post',
  (req, res, next) => {
    upload.single('media')(req, res, (err) => {
      if (err) {
        return res.status(400).json({
          error: err.code === 'LIMIT_FILE_SIZE' ? 'File is too large (max 300 MB)' : 'Upload failed',
        });
      }
      next();
    });
  },
  async (req, res) => {
    const fail = (code, msg) => {
      if (req.file) fs.unlink(req.file.path, () => {});
      return res.status(code).json({ error: msg });
    };
    if (!authed(req.body.password)) return fail(401, 'Wrong password');
    const channel = channels.find((x) => x.id === String(req.body.channel || 'main'));
    if (!channel) return fail(400, 'Unknown channel');
    if (!req.file) return fail(400, 'Please choose a photo or video');
    if (!PUBLIC_URL) return fail(500, 'PUBLIC_URL is not set');
    if (!getAccounts(channel.id).length) return fail(400, 'This channel has no accounts yet. Connect one first.');

    const isVideo = req.file.mimetype.startsWith('video/');
    const isImage = req.file.mimetype.startsWith('image/');
    if (!isVideo && !isImage) return fail(400, 'Please choose a photo or a video');

    let name;
    try {
      name = await prepareMedia(req.file, isVideo);
    } catch (e) {
      return res.status(400).json({ error: e.message });
    }

    const wanted = req.body.scheduleAt ? Date.parse(req.body.scheduleAt) : NaN;
    const scheduled = !isNaN(wanted) && wanted > Date.now() + 60 * 1000;
    const id = crypto.randomBytes(6).toString('hex');
    const job = {
      id,
      name,
      isVideo,
      caption: req.body.caption || '',
      channel: channel.id,
      runAt: scheduled ? wanted : Date.now(),
      status: scheduled ? 'scheduled' : 'running',
      done: false,
      results: [],
      note: scheduled ? 'Scheduled' : 'Preparing...',
    };
    jobs.set(id, job);
    res.json({ jobId: id, scheduled });

    if (scheduled) saveScheduled();
    else runSafely(job);
  }
);

app.get('/status/:id', (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) return res.status(404).json({ error: 'Job not found' });
  res.json({ done: job.done, status: job.status, results: job.results, note: job.note, error: job.error });
});

app.post('/scheduled/list', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  const items = [...jobs.values()]
    .filter((j) => j.status === 'scheduled' && j.channel === c.id)
    .sort((a, b) => a.runAt - b.runAt)
    .map((j) => ({ id: j.id, runAt: j.runAt, isVideo: j.isVideo, caption: j.caption.slice(0, 60) }));
  res.json({ items });
});

app.post('/scheduled/cancel', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const job = jobs.get(req.body.id);
  if (!job || job.status !== 'scheduled') return res.status(404).json({ error: 'Not found' });
  jobs.delete(job.id);
  fs.unlink(path.join(UPLOADS, job.name), () => {});
  saveScheduled();
  res.json({ ok: true });
});

// ---------- routes: dashboard ----------
// a post follows its account if the account is moved to another channel
function channelOf(m, where) {
  return (where || new Map(getAccounts().map((a) => [a.id, a.channel]))).get(String(m.accountId)) || m.channel;
}
function postsOf(channelId) {
  const where = new Map(getAccounts().map((a) => [a.id, a.channel]));
  return media.filter((m) => channelOf(m, where) === channelId);
}
// Move a removed post's views into its channel's running total, so total views never go down
function foldAway(list) {
  const where = new Map(getAccounts().map((a) => [a.id, a.channel]));
  list.forEach((m) => {
    const c = channelOf(m, where);
    totals[c] = (totals[c] || 0) + (m.views || 0);
  });
  const gone = new Set(list);
  media = media.filter((m) => !gone.has(m));
  saveTotals();
  saveMedia();
}
function prune() {
  const where = new Map(getAccounts().map((a) => [a.id, a.channel]));
  const keepTop = new Set();
  new Set(media.map((m) => channelOf(m, where))).forEach((c) => {
    topThree(media.filter((m) => channelOf(m, where) === c)).forEach((m) => keepTop.add(m));
  });
  const old = [];
  let changed = false;
  media.forEach((m) => {
    if (keepTop.has(m) || Date.now() - Date.parse(m.at) < SHOW_MS) return;
    if (m.link) {
      delete m.link;
      changed = true;
    }
    if (Date.now() - Date.parse(m.at) > 30 * 24 * 60 * 60 * 1000) old.push(m);
  });
  if (old.length) foldAway(old);
  else if (changed) saveMedia();
}
setTimeout(prune, 5000);
setInterval(prune, 30 * 60 * 1000);
const recent = (m) => Date.now() - Date.parse(m.at) < SHOW_MS;
const topThree = (list) => list.filter((m) => m.kind === 'Reel' && m.views > 0).sort((a, b) => b.views - a.views).slice(0, TOP_N);

// Ask Instagram for new counts only when the saved one is old: 10 minutes for new and top videos,
// once a day for videos up to 30 days old, never after that.
async function updateViews(list) {
  const top = new Set(topThree(list));
  const due = list.filter((m) => {
    if (m.kind !== 'Reel' || !m.mediaId) return false;
    let wait = Infinity;
    if (recent(m) || top.has(m)) wait = 10 * 60 * 1000;
    else if (Date.now() - Date.parse(m.at) < 30 * 24 * 60 * 60 * 1000 || m.views === undefined) wait = 24 * 60 * 60 * 1000;
    return Date.now() - (m.checkedAt || 0) > wait;
  });
  const accounts = new Map(getAccounts().map((a) => [a.id, a]));
  for (let i = 0; i < due.length; i += 10) {
    await Promise.all(
      due.slice(i, i + 10).map(async (m) => {
        m.checkedAt = Date.now();
        try {
          const acc = accounts.get(String(m.accountId));
          if (!acc) throw new Error('Account was removed from this site');
          const r = await fetch(`https://graph.facebook.com/v24.0/${m.mediaId}/insights?metric=views&access_token=${encodeURIComponent(acc.token)}`);
          const j = await r.json();
          if (!r.ok || j.error) throw new Error((j.error && j.error.message) || 'Instagram API error');
          const d = j.data && j.data[0];
          const value = d && ((d.values && d.values[0] && d.values[0].value) ?? (d.total_value && d.total_value.value));
          if (typeof value !== 'number') throw new Error('No view count yet');
          m.views = value;
          m.viewError = '';
        } catch (e) {
          m.viewError = e.message;
        }
      })
    );
  }
  if (due.length) saveMedia();
}
// keep counts saved even when nobody opens the site
setInterval(() => {
  updateViews(media).catch((e) => console.error('Views update failed:', e.message));
}, 60 * 60 * 1000);

const show = (m) => ({ id: m.id, account: m.account, kind: m.kind, link: m.link, at: m.at, submitted: m.submitted, views: m.views ?? null, error: m.viewError || '' });
const pendingOf = (list) => list.filter((m) => recent(m) && !m.submitted).length;

function dashRoute(url, handler) {
  app.post(url, async (req, res) => {
    if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
    const c = getChannel(req, res);
    if (!c) return;
    try {
      await handler(req, res, postsOf(c.id));
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  });
}
dashRoute('/dash/list', async (req, res, mine) => {
  prune();
  mine = postsOf(req.body.channel);
  await updateViews(mine);
  res.json({
    total: (totals[req.body.channel] || 0) + mine.reduce((sum, m) => sum + (m.views || 0), 0),
    top: topThree(mine).map(show),
    items: mine.filter(recent).reverse().map(show),
    pending: pendingOf(mine),
  });
});
dashRoute('/dash/pending', (req, res, mine) => res.json({ pending: pendingOf(mine) }));
dashRoute('/dash/mark', (req, res, mine) => {
  const m = mine.find((x) => x.id === req.body.id);
  if (!m) return res.status(404).json({ error: 'Not found' });
  m.submitted = req.body.submitted === '1';
  saveMedia();
  res.json({ ok: true });
});
dashRoute('/dash/mark-all', (req, res, mine) => {
  mine.filter(recent).forEach((m) => (m.submitted = true));
  saveMedia();
  res.json({ ok: true });
});
dashRoute('/dash/remove', (req, res, mine) => {
  const m = mine.find((x) => x.id === req.body.id);
  if (!m) return res.status(404).json({ error: 'Not found' });
  foldAway([m]);
  res.json({ ok: true });
});
dashRoute('/dash/remove-all', (req, res) => {
  foldAway(postsOf(req.body.channel).filter(recent));
  res.json({ ok: true });
});
dashRoute('/dash/link', async (req, res, mine) => {
  const m = mine.find((x) => x.id === req.body.id);
  const acc = m && getAccounts().find((a) => a.id === String(m.accountId));
  const link = acc && m.mediaId && (await getPermalink(m.mediaId, acc.token));
  if (!link) return res.status(400).json({ error: 'Instagram did not return the link yet. Try again in a minute.' });
  m.link = link;
  saveMedia();
  res.json({ ok: true });
});

// ---------- routes: daily queue ----------
app.post('/queue/get', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  const q = getQueue(c.id);
  res.json({
    configured: Boolean(DRIVE_API_KEY),
    persistent: Boolean(process.env.DATA_DIR),
    enabled: q.enabled,
    folderId: q.folderId,
    time: q.time,
    perDay: q.perDay,
    gap: q.gap,
    startToday: q.startToday,
    caption: q.caption,
    lastStatus: q.lastStatus,
    postedCount: q.posted.length,
    running: queueBusy.has(c.id),
    serverNow: Date.now(),
    freeMB: freeMB(),
    sched: queueSchedule(q),
    accounts: getAccounts(c.id).map((a) => a.name),
  });
});

app.post('/queue/save', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  const q = getQueue(c.id);
  const folderInput = String(req.body.folder || '').trim();
  const folderId = folderInput ? extractFolderId(folderInput) : '';
  if (folderInput && !folderId) {
    return res.status(400).json({ error: 'That does not look like a Google Drive folder link' });
  }
  const time = String(req.body.time || '');
  if (!/^([01]\d|2[0-3]):[0-5]\d$/.test(time)) return res.status(400).json({ error: 'Choose a valid time' });

  let tz = String(req.body.tz || 'UTC');
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: tz });
  } catch (e) {
    tz = 'UTC';
  }

  if (folderId !== q.folderId) q.posted = []; // new folder means a new queue
  const perDay = Math.min(3, Math.max(1, parseInt(req.body.perDay, 10) || 1));
  let gap = parseInt(req.body.gap, 10);
  if (!GAPS.includes(gap)) gap = 120;
  q.perDay = perDay;
  q.gap = gap;
  q.folderId = folderId;
  q.time = time;
  q.tz = tz;
  q.caption = String(req.body.caption || '').slice(0, 2000);
  q.enabled = req.body.enabled === '1';
  q.startToday = req.body.startToday === '1';

  const startsNow = settleStart(q);
  saveQueues();
  res.json({ ok: true, startsNow, sched: queueSchedule(q) });
});

app.post('/queue/skip-today', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  const q = getQueue(c.id);
  if (!q.enabled) return res.status(400).json({ error: 'Daily posting is off' });
  skipToday(q);
  saveQueues();
  res.json({ ok: true, sched: queueSchedule(q) });
});

app.post('/queue/list', async (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  const q = getQueue(c.id);
  try {
    const files = await listDriveVideos(q);
    let nextMarked = false;
    const items = files.map((f) => {
      const state = videoState(q, f);
      const next = state === 'waiting' && !nextMarked;
      if (next) nextMarked = true;
      return { name: f.name, state, next };
    });
    res.json({ items });
  } catch (e) {
    res.status(400).json({ error: e.message });
  }
});

app.post('/queue/run-now', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  if (!enqueueRun(c.id)) return res.status(409).json({ error: 'A queue post is already running for this channel' });
  res.json({ ok: true });
});

// ---------- routes: accounts and Connect button ----------
const states = new Map();

app.post('/accounts/list', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  // Tokens are never sent to the browser
  res.json({ items: getAccounts(c.id).map((a) => ({ id: a.id, name: a.name, source: a.source })) });
});

app.post('/accounts/remove', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const before = connected.length;
  connected = connected.filter((a) => String(a.id) !== String(req.body.id));
  if (connected.length === before) {
    return res.status(404).json({ error: 'Only accounts added with the Connect button can be removed here' });
  }
  saveConnected();
  res.json({ ok: true });
});

app.post('/accounts/move', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const to = channels.find((c) => c.id === String(req.body.to));
  if (!to) return res.status(400).json({ error: 'Unknown channel' });
  if (!META_APP_SECRET) return res.status(400).json({ error: 'META_APP_SECRET is needed to move accounts' });
  const id = String(req.body.id);
  const acc = getAccounts().find((a) => a.id === id);
  if (!acc) return res.status(404).json({ error: 'Account not found' });
  if (acc.channel === to.id) return res.json({ ok: true });
  const i = connected.findIndex((c) => String(c.id) === id);
  if (i >= 0) connected[i].channel = to.id;
  else connected.push({ id, name: acc.name, token: acc.token, channel: to.id }); // account set in ACCOUNTS: keep its token, give it a channel
  saveConnected();
  res.json({ ok: true });
});

app.post('/connect/start', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  const c = getChannel(req, res);
  if (!c) return;
  if (!META_APP_ID || !META_APP_SECRET || !IG_CONFIG_ID || !PUBLIC_URL) {
    return res.status(500).json({
      error: 'Connect is not set up yet. Add META_APP_ID, META_APP_SECRET and IG_CONFIG_ID in Railway.',
    });
  }
  const state = crypto.randomBytes(16).toString('hex');
  states.set(state, { expires: Date.now() + 10 * 60 * 1000, channel: c.id });
  const url =
    'https://www.facebook.com/' + GRAPH_VERSION + '/dialog/oauth?' +
    new URLSearchParams({
      client_id: META_APP_ID,
      config_id: IG_CONFIG_ID,
      redirect_uri: PUBLIC_URL + '/connect/callback',
      response_type: 'code',
      state,
    }).toString();
  res.json({ url });
});

app.get('/connect/callback', async (req, res) => {
  const { code, state, error } = req.query;
  const st = states.get(state);
  states.delete(state);
  if (!st || st.expires < Date.now()) return res.redirect('/?connect=expired');
  if (error || !code) return res.redirect('/?connect=cancelled');

  try {
    const tr = await fetch(
      API + '/oauth/access_token?' +
        new URLSearchParams({
          client_id: META_APP_ID,
          client_secret: META_APP_SECRET,
          redirect_uri: PUBLIC_URL + '/connect/callback',
          code: String(code),
        }).toString()
    );
    const tj = await tr.json();
    if (!tr.ok || tj.error || !tj.access_token) {
      throw new Error((tj.error && tj.error.message) || 'Token exchange failed');
    }
    const token = tj.access_token;

    const ar = await fetch(
      API + '/me/assigned_instagram_accounts?' +
        new URLSearchParams({ fields: 'id,username', access_token: token }).toString()
    );
    const aj = await ar.json();
    if (!ar.ok || aj.error) throw new Error((aj.error && aj.error.message) || 'Could not read accounts');

    const list = aj.data || [];
    if (!list.length) return res.redirect('/?connect=none');

    const result = applyConnectedAccounts(list, token, st.channel);
    saveConnected();
    if (result.added > 0) {
      return res.redirect('/?connect=ok&n=' + result.added + '&skip=' + result.existing.length);
    }
    const who = result.existing
      .slice(0, 4)
      .map((e) => '@' + e.name + ' (' + e.channelName + ')')
      .join(', ');
    const elsewhere = result.existing.some((e) => e.channelId !== st.channel);
    return res.redirect('/?connect=' + (elsewhere ? 'dup_other' : 'dup_here') + '&who=' + encodeURIComponent(who));
  } catch (e) {
    console.error('Connect failed:', e.message);
    res.redirect('/?connect=failed');
  }
});

// ---------- page ----------
app.get('/', (req, res) => {
  res.send(`<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#5b5bf0">
<title>Postonce</title>
<style>
  :root{
    --bg:#f3f4f8;--card:#ffffff;--text:#14151a;--muted:#6b7280;--line:#e6e8ef;
    --primary:#5b5bf0;--primary2:#7c5cf6;--ok:#12a150;--bad:#d92d20;--soft:#eef0ff;--radius:14px;
  }
  @media (prefers-color-scheme: dark){
    :root{--bg:#0f1115;--card:#181b22;--text:#eceef3;--muted:#9aa0ad;--line:#272b35;--soft:#22254a;--ok:#34c37a;--bad:#f2726a}
  }
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--text);font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;-webkit-text-size-adjust:100%}
  .wrap{max-width:520px;margin:0 auto;padding:12px 12px 90px}
  .brand{display:flex;align-items:center;gap:8px;font-weight:800;font-size:20px;margin:4px 2px 10px;letter-spacing:-.3px}
  .logo{width:26px;height:26px;border-radius:8px;background:linear-gradient(135deg,var(--primary),var(--primary2))}
  .card{background:var(--card);border:1px solid var(--line);border-radius:var(--radius);padding:12px;margin-bottom:10px;box-shadow:0 1px 2px rgba(16,24,40,.04)}
  .stack>*+*{margin-top:8px}
  .row{display:flex;gap:8px;align-items:center}
  .grow{flex:1;min-width:0}
  label.l{display:block;font-size:12px;font-weight:600;color:var(--muted);margin:0 0 4px}
  .in{width:100%;font:inherit;font-size:16px;padding:9px 11px;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--text);outline:none}
  .in:focus{border-color:var(--primary);box-shadow:0 0 0 3px rgba(91,91,240,.15)}
  textarea.in{resize:vertical;min-height:64px}
  .btn{font:inherit;font-size:14px;font-weight:600;padding:9px 13px;border-radius:10px;border:1px solid var(--line);background:var(--card);color:var(--text);cursor:pointer;white-space:nowrap}
  .btn:active{transform:scale(.98)}
  .btn:disabled{opacity:.5}
  .btn.primary{background:linear-gradient(135deg,var(--primary),var(--primary2));color:#fff;border:0}
  .btn.block{display:block;width:100%}
  .btn.sm{padding:6px 10px;font-size:13px;border-radius:8px}
  .btn.danger{color:var(--bad)}
  .btn.ok{color:var(--ok)}
  .tabs{display:flex;gap:6px;overflow-x:auto;padding:2px 0 10px;position:sticky;top:0;background:var(--bg);z-index:5;scrollbar-width:none}
  .tabs::-webkit-scrollbar{display:none}
  .tab{font:inherit;font-size:14px;font-weight:600;padding:8px 14px;border-radius:999px;border:1px solid var(--line);background:var(--card);color:var(--muted);cursor:pointer;white-space:nowrap}
  .tab.active{background:var(--primary);border-color:var(--primary);color:#fff}
  .badge{display:inline-block;min-width:18px;padding:0 6px;margin-left:4px;border-radius:999px;background:var(--bad);color:#fff;font-size:11px;line-height:18px;text-align:center}
  .badge:empty{display:none}
  .panel{display:none}.panel.active{display:block}
  h2{font-size:16px;margin:0 0 2px}
  .muted{color:var(--muted);font-size:13px}
  .drop{display:block;border:1.5px dashed var(--line);border-radius:12px;padding:16px;text-align:center;color:var(--muted);cursor:pointer;background:var(--bg)}
  .drop b{color:var(--primary)}
  #pv img,#pv video{display:block;max-width:100%;max-height:220px;border-radius:10px;margin:0 auto}
  .line{padding:7px 0;border-top:1px solid var(--line);font-size:14px}
  .line:first-child{border-top:0}
  .ok-t{color:var(--ok)}.bad-t{color:var(--bad)}
  .notice{background:var(--soft);border-radius:10px;padding:8px 10px;font-size:13px;color:var(--text)}
  .notice.warn{background:rgba(217,45,32,.1);color:var(--bad)}
  .chips{display:flex;gap:6px;margin-bottom:8px}
  .chip{font:inherit;font-size:13px;font-weight:600;padding:5px 11px;border-radius:999px;border:1px solid var(--line);background:var(--card);color:var(--muted);cursor:pointer}
  .chip.active{background:var(--soft);color:var(--primary);border-color:var(--primary)}
  .tools{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:6px}
  .lk{padding:10px 0;border-top:1px solid var(--line)}
  .lk:first-child{border-top:0}
  .lk.done{opacity:.55}
  .lk .meta{font-size:12px;color:var(--muted);display:flex;gap:6px;flex-wrap:wrap}
  .lk .meta b{color:var(--text)}
  .url{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:13px;color:var(--primary);margin:3px 0 7px;text-decoration:none}
  .acts{display:flex;gap:6px}
  .empty{text-align:center;color:var(--muted);padding:18px 8px;font-size:14px}
  .timer{background:linear-gradient(135deg,var(--primary),var(--primary2));color:#fff;border-radius:12px;padding:12px 14px;text-align:center}
  .timer .tl{font-size:12px;opacity:.9}
  .timer .tt{font-size:30px;font-weight:800;letter-spacing:1px;font-variant-numeric:tabular-nums;margin:2px 0}
  .timer .ts{font-size:12px;opacity:.9}
  .switch{display:block;position:relative;width:44px;height:26px;flex:none;margin:0}
  .switch input{opacity:0;width:0;height:0;position:absolute}
  .slider{position:absolute;inset:0;background:#c7cad6;border-radius:26px;transition:.2s;cursor:pointer}
  .slider:before{content:"";position:absolute;height:20px;width:20px;left:3px;top:3px;background:#fff;border-radius:50%;transition:.2s}
  .switch input:checked+.slider{background:var(--primary)}
  .switch input:checked+.slider:before{transform:translateX(18px)}
  #toast{position:fixed;left:50%;bottom:22px;transform:translate(-50%,20px);background:#1f2230;color:#fff;padding:10px 16px;border-radius:12px;font-size:14px;opacity:0;pointer-events:none;transition:.25s;max-width:90%;z-index:20;text-align:center}
  #toast.show{opacity:1;transform:translate(-50%,0)}
  #toast.ok{background:#0f7a40}#toast.bad{background:#b42318}
  a{color:var(--primary)}
</style></head><body>
<div class="wrap">
  <div class="brand"><span class="logo"></span>Postonce</div>

  <div class="card stack">
    <div class="row">
      <input class="in grow" type="password" id="pw" placeholder="Password" autocomplete="current-password">
      <button class="btn primary" id="unlock" type="button">Unlock</button>
    </div>
    <div class="row">
      <select class="in grow" id="chan"><option value="main">Main</option></select>
      <button class="btn" id="addchan" type="button">+ New</button>
      <button class="btn danger" id="delchan" type="button">Delete</button>
    </div>
    <div class="muted">Each channel has its own accounts, Drive folder, queue and links.</div>
  </div>

  <nav class="tabs" id="tabs">
    <button class="tab active" data-tab="post" type="button">Post</button>
    <button class="tab" data-tab="queue" type="button">Queue</button>
    <button class="tab" data-tab="dash" type="button">Dashboard<span class="badge" id="lcount"></span></button>
    <button class="tab" data-tab="accounts" type="button">Accounts</button>
    <button class="tab" data-tab="sched" type="button">Scheduled</button>
  </nav>

  <section class="panel active" id="tab-post">
    <div class="card">
      <form id="f" class="stack">
        <label class="drop" for="media"><span id="droptext">Tap to choose a <b>photo or video</b></span></label>
        <input type="file" id="media" accept="image/*,video/*" hidden>
        <div id="pv"></div>
        <textarea class="in" id="caption" rows="3" placeholder="Caption"></textarea>
        <div>
          <label class="l" for="when">Schedule (optional)</label>
          <input class="in" type="datetime-local" id="when">
        </div>
        <button class="btn primary block" id="b">Post now</button>
        <div class="muted">Videos post as Reels (MP4, up to 300 MB). Leave the schedule empty to post right away.</div>
      </form>
    </div>
    <div class="card" id="outcard" style="display:none"><div id="out"></div></div>
  </section>

  <section class="panel" id="tab-queue">
    <div class="card stack">
      <div class="timer"><div class="tl" id="qtl">Next video in</div><div class="tt" id="qtt">--:--:--</div><div class="ts" id="qts">Unlock to see the timer</div></div>
      <div class="muted" id="qacc"></div>
      <div class="muted" id="qfree"></div>
      <div><h2>Daily video queue</h2><div class="muted">Posts 1 to 3 videos a day from a Google Drive folder, in file-name order.</div></div>
      <div id="qmsg"></div>
      <div>
        <label class="l" for="qfolder">Google Drive folder link</label>
        <input class="in" id="qfolder" placeholder="https://drive.google.com/drive/folders/...">
      </div>
      <div class="row">
        <div class="grow"><label class="l" for="qtime">Post every day at</label><input class="in" type="time" id="qtime" value="09:00"></div>
        <div><label class="l">Daily posting</label><label class="switch"><input type="checkbox" id="qon"><span class="slider"></span></label></div>
      </div>
      <div class="row">
        <label class="switch"><input type="checkbox" id="qstart"><span class="slider"></span></label>
        <div class="grow"><b style="font-size:14px">Start today if the time has passed</b><div class="muted">Off (recommended): the first video waits for the next daily time.</div></div>
      </div>
      <div class="row">
        <div class="grow"><label class="l" for="qper">Videos per day</label>
          <select class="in" id="qper"><option value="1">1 video</option><option value="2">2 videos</option><option value="3">3 videos</option></select></div>
        <div class="grow" id="qgapbox"><label class="l" for="qgap">Gap between videos</label>
          <select class="in" id="qgap"><option value="30">30 minutes</option><option value="60">1 hour</option><option value="120">2 hours</option><option value="240">4 hours</option><option value="360">6 hours</option></select></div>
      </div>
      <div>
        <label class="l" for="qcap">Caption (use {name} for the file name)</label>
        <textarea class="in" id="qcap" rows="2"></textarea>
      </div>
      <div class="row">
        <button class="btn primary grow" id="qsave" type="button">Save</button>
        <button class="btn grow" id="qnow" type="button">Post next now</button>
      </div>
      <div class="muted" id="qstatus"></div>
      <button class="btn sm" id="qskip" type="button">Skip the videos still waiting today</button>
    </div>
    <div class="card" id="qlistcard" style="display:none"><h2>Videos in folder</h2><div id="qlist"></div></div>
  </section>

  <section class="panel" id="tab-dash">
    <div class="card">
      <h2>Total views</h2>
      <div id="vtotal" style="font-size:28px;font-weight:700"></div>
    </div>
    <div class="card">
      <h2>Top 5 videos (all time)</h2>
      <div id="vtop"></div>
    </div>
    <div class="card">
      <h2>Posted in the last 2 hours</h2>
      <div class="tools">
        <button class="btn sm" id="copyall" type="button">Copy all</button>
        <button class="btn sm ok" id="markall" type="button">Mark all posted</button>
        <button class="btn sm danger" id="removeall" type="button">Remove all</button>
      </div>
      <div id="vlist"></div>
    </div>
  </section>

  <section class="panel" id="tab-accounts">
    <div class="card stack">
      <div><h2>Accounts</h2><div class="muted">Connecting adds the account to the channel selected above.</div></div>
      <div id="accmsg"></div>
      <button class="btn primary block" id="connect" type="button">Connect Instagram account</button>
      <div id="acc"></div>
    </div>
  </section>

  <section class="panel" id="tab-sched">
    <div class="card">
      <h2>Scheduled posts</h2>
      <div class="muted" style="margin-bottom:6px">Waiting to go out in this channel.</div>
      <div id="sch"></div>
    </div>
  </section>
</div>
<div id="toast"></div>
<script>
var $=function(id){return document.getElementById(id)};
var pw=$('pw'),chan=$('chan'),toastEl=$('toast'),media=$('media'),when=$('when'),b=$('b'),out=$('out'),pv=$('pv');
var qper=$('qper'),qgap=$('qgap'),qgapbox=$('qgapbox'),qmsg=$('qmsg'),qfolder=$('qfolder'),qtime=$('qtime'),qcap=$('qcap'),qon=$('qon'),qstatus=$('qstatus'),qlist=$('qlist'),lklist=$('lklist'),acc=$('acc'),sch=$('sch');
var currentTab='post',dItems=[],toastTimer=null,chanList=[];

function toast(msg,type){toastEl.textContent=msg;toastEl.className='show '+(type||'');clearTimeout(toastTimer);toastTimer=setTimeout(function(){toastEl.className=''},3200+Math.min(msg.length,200)*35)}
function needPw(){if(!pw.value){toast('Enter your password first','bad');return false}return true}
function post(url,data){data=data||{};data.password=pw.value;data.channel=chan.value;return fetch(url,{method:'POST',body:new URLSearchParams(data)}).then(function(r){return r.json()})}
function sleep(ms){return new Promise(function(r){setTimeout(r,ms)})}
function fmt(iso){return new Date(iso).toLocaleString([],{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'})}
function el(tag,cls,text){var e=document.createElement(tag);if(cls)e.className=cls;if(text!==undefined)e.textContent=text;return e}
function copyText(t){
  if(navigator.clipboard&&window.isSecureContext){return navigator.clipboard.writeText(t)}
  return new Promise(function(res,rej){
    var ta=document.createElement('textarea');ta.value=t;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();
    try{document.execCommand('copy')?res():rej()}catch(e){rej(e)}
    document.body.removeChild(ta);
  });
}

/* ---------- tabs ---------- */
function showTab(name){
  currentTab=name;
  Array.prototype.forEach.call(document.querySelectorAll('.tab'),function(t){t.classList.toggle('active',t.getAttribute('data-tab')===name)});
  Array.prototype.forEach.call(document.querySelectorAll('.panel'),function(p){p.classList.toggle('active',p.id==='tab-'+name)});
  if(!pw.value)return;
  if(name==='dash')loadDash();
  if(name==='accounts')loadAccounts();
  if(name==='sched')loadScheduled();
  if(name==='queue')loadQueue();
}
$('tabs').addEventListener('click',function(e){var t=e.target.closest('.tab');if(t)showTab(t.getAttribute('data-tab'))});

/* ---------- channels ---------- */
try{var savedChan=localStorage.getItem('chan');if(savedChan&&savedChan!=='main'){var o=el('option','','Selected channel');o.value=savedChan;chan.appendChild(o);chan.value=savedChan}}catch(e){}
async function loadChannels(quiet){
  if(!pw.value)return false;
  try{
    var j=await post('/channels/list');
    if(j.error){if(!quiet)toast(j.error,'bad');return false}
    var saved='main';try{saved=localStorage.getItem('chan')||'main'}catch(e){}
    if(!j.items.some(function(c){return c.id===saved}))saved='main';
    chan.innerHTML='';chanList=j.items;
    j.items.forEach(function(c){var o=el('option','',c.name+' ('+c.accounts+')');o.value=c.id;chan.appendChild(o)});
    chan.value=saved;
    return true;
  }catch(err){if(!quiet)toast('Could not connect. Try again.','bad');return false}
}
function resetPanels(){qInfo=null;$('qfree').textContent='';$('qacc').textContent='';$('qtt').textContent='--:--:--';$('qtl').textContent='Next video in';$('qts').textContent='Unlock to see the timer';out.innerHTML='';$('outcard').style.display='none';lklist.innerHTML='';acc.innerHTML='';sch.innerHTML='';qlist.innerHTML='';$('qlistcard').style.display='none';qmsg.innerHTML='';qstatus.textContent='';setBadge(0)}
async function unlock(){
  if(!needPw())return;
  var ok=await loadChannels();
  if(ok){toast('Unlocked','ok');refreshBadge();showTab(currentTab)}
}
$('unlock').addEventListener('click',unlock);
pw.addEventListener('keydown',function(e){if(e.key==='Enter'){e.preventDefault();unlock()}});
chan.addEventListener('change',function(){try{localStorage.setItem('chan',chan.value)}catch(e){}resetPanels();if(pw.value){refreshBadge();showTab(currentTab)}});
$('addchan').addEventListener('click',async function(){
  if(!needPw())return;
  var name=prompt('Name for the new channel');
  if(!name)return;
  var j=await post('/channels/add',{name:name});
  if(j.error){toast(j.error,'bad');return}
  try{localStorage.setItem('chan',j.id)}catch(e){}
  await loadChannels();resetPanels();toast('Channel created. Connect its accounts.','ok');showTab('accounts');
});
$('delchan').addEventListener('click',async function(){
  if(!needPw())return;
  var o=chan.options[chan.selectedIndex];
  if(!confirm('Delete the channel "'+(o?o.textContent:'')+'" and its queue, links and views?'))return;
  var j=await post('/channels/delete');
  if(j.error){toast(j.error,'bad');return}
  try{localStorage.setItem('chan','main')}catch(e){}
  await loadChannels();resetPanels();refreshBadge();toast('Channel deleted','ok');
});

/* ---------- posting ---------- */
media.addEventListener('change',function(){
  pv.innerHTML='';
  var x=media.files[0];
  if(!x){$('droptext').innerHTML='Tap to choose a <b>photo or video</b>';return}
  $('droptext').textContent=x.name;
  var v=x.type.indexOf('video')===0,e=document.createElement(v?'video':'img');
  e.src=URL.createObjectURL(x);
  if(v){e.controls=true;e.muted=true}
  pv.appendChild(e);
});
when.addEventListener('input',function(){b.textContent=when.value?'Schedule post':'Post now'});
function upload(fd,onProgress){
  return new Promise(function(resolve,reject){
    var x=new XMLHttpRequest();
    x.open('POST','/post');
    x.upload.onprogress=function(e){if(e.lengthComputable)onProgress(Math.round(e.loaded/e.total*100))};
    x.onload=function(){try{resolve(JSON.parse(x.responseText))}catch(e){reject(new Error('bad response'))}};
    x.onerror=function(){reject(new Error('network'))};
    x.onabort=function(){reject(new Error('network'))};
    x.ontimeout=function(){reject(new Error('network'))};
    x.send(fd);
  });
}
function outShow(msg,cls){$('outcard').style.display='block';out.innerHTML='';out.appendChild(el('div','line '+(cls||''),msg))}
function renderResults(s){
  $('outcard').style.display='block';out.innerHTML='';
  s.results.forEach(function(x){
    var d=el('div','line '+(x.ok?'ok-t':'bad-t'),x.account+': '+(x.ok?'posted':'failed - '+x.error));
    if(x.ok&&x.link&&x.link.indexOf('https://')===0){
      d.appendChild(document.createTextNode(' - '));
      var a=el('a','','View post');a.href=x.link;a.target='_blank';a.rel='noopener';d.appendChild(a);
    }
    out.appendChild(d);
  });
  if(!s.done&&s.note)out.appendChild(el('div','line',s.note));
}
$('f').addEventListener('submit',async function(e){
  e.preventDefault();
  if(!needPw())return;
  if(!media.files[0]){toast('Choose a photo or video first','bad');return}
  b.disabled=true;outShow('Uploading... 0%');
  var fd=new FormData();
  fd.append('media',media.files[0]);fd.append('caption',$('caption').value);fd.append('password',pw.value);fd.append('channel',chan.value);
  if(when.value)fd.append('scheduleAt',new Date(when.value).toISOString());
  var j;
  try{j=await upload(fd,function(p){outShow('Uploading... '+p+'%')})}
  catch(err){outShow('Upload interrupted. Keep the screen on, use Wi-Fi if you can, then tap the button again.','bad-t');b.disabled=false;return}
  if(j.error){outShow(j.error,'bad-t');b.disabled=false;return}
  if(j.scheduled){outShow('Scheduled. It will post by itself, even if you close this page.','ok-t');toast('Scheduled','ok');b.disabled=false;return}
  var fails=0,s;
  while(true){
    await sleep(3000);
    try{
      var rs=await fetch('/status/'+j.jobId);
      if(rs.status===404){outShow('Lost track of this post (the server may have restarted). Check your Instagram accounts before trying again.','bad-t');break}
      s=await rs.json();fails=0;
    }catch(err){
      fails++;
      if(fails>=10){outShow('Connection lost. Your post may still be going out. Check Instagram before trying again.','bad-t');break}
      continue;
    }
    renderResults(s);
    if(s.done){if(s.error)out.appendChild(el('div','line bad-t',s.error));break}
  }
  b.disabled=false;refreshBadge();
});

/* ---------- dashboard ---------- */
function setBadge(n){$('lcount').textContent=n>0?String(n):''}
async function refreshBadge(){try{var j=await post('/dash/pending');if(!j.error)setBadge(j.pending)}catch(e){}}
function postRow(it,rank){
  var row=el('div','lk');
  var meta=el('div','meta');
  meta.appendChild(el('b','',(rank?'#'+rank+' ':'')+'@'+it.account));
  meta.appendChild(document.createTextNode(it.kind+' - '+fmt(it.at)));
  if(it.kind==='Reel')meta.appendChild(el('b','',it.views===null?'views: -':it.views.toLocaleString()+' views'));
  if(it.submitted&&!rank)meta.appendChild(document.createTextNode('(posted)'));
  row.appendChild(meta);
  var acts=el('div','acts');
  if(it.link){
    var a=el('a','url',it.link);a.href=it.link;a.target='_blank';a.rel='noopener';row.appendChild(a);
    var c=el('button','btn sm','Copy');c.type='button';
    c.addEventListener('click',function(){copyText(it.link).then(function(){toast('Link copied','ok')},function(){toast('Could not copy. Press and hold the link.','bad')})});
    acts.appendChild(c);
  }else{
    var r=el('button','btn sm','Get link');r.type='button';
    r.addEventListener('click',async function(){var j=await post('/dash/link',{id:it.id});if(j.error){toast(j.error,'bad');return}loadDash()});
    acts.appendChild(r);
  }
  if(!rank){
    var m=el('button','btn sm '+(it.submitted?'':'ok'),it.submitted?'Undo':'Mark posted');m.type='button';
    m.addEventListener('click',async function(){await post('/dash/mark',{id:it.id,submitted:it.submitted?'0':'1'});loadDash()});
    acts.appendChild(m);
  }
  var x=el('button','btn sm danger','Remove');x.type='button';
  x.addEventListener('click',async function(){if(!confirm('Remove this video from the dashboard? Its views stay in the total.'))return;await post('/dash/remove',{id:it.id});loadDash()});
  acts.appendChild(x);
  row.appendChild(acts);
  if(it.error)row.appendChild(el('div','muted',it.error));
  return row;
}
function clearDash(){dItems=[];$('vtotal').textContent='';$('vtop').innerHTML='';$('vlist').innerHTML=''}
async function loadDash(){
  if(!needPw())return;
  var asked=chan.value;
  if(!$('vlist').firstChild)$('vlist').textContent='Loading...';
  try{
    var j=await post('/dash/list');
    if(asked!==chan.value)return;
    if(j.error){$('vlist').textContent=j.error;return}
    clearDash();dItems=j.items;setBadge(j.pending);
    $('vtotal').textContent=j.total.toLocaleString();
    if(!j.top.length)$('vtop').appendChild(el('div','empty','No views yet.'));
    j.top.forEach(function(it,i){$('vtop').appendChild(postRow(it,i+1))});
    if(!j.items.length)$('vlist').appendChild(el('div','empty','No posts in the last 2 hours.'));
    j.items.forEach(function(it){$('vlist').appendChild(postRow(it))});
  }catch(err){$('vlist').textContent='Could not load. Try again.'}
}
chan.addEventListener('change',clearDash);
setInterval(function(){if(currentTab==='dash'&&pw.value)loadDash()},60000);
$('copyall').addEventListener('click',function(){
  var list=dItems.filter(function(i){return !i.submitted&&i.link}).map(function(i){return i.link});
  if(!list.length){toast('No links to copy','bad');return}
  copyText(list.join('\\n')).then(function(){toast(list.length+' links copied','ok')},function(){toast('Could not copy','bad')});
});
$('removeall').addEventListener('click',async function(){
  if(!needPw())return;
  if(!confirm('Remove every video in this list? Their views stay in the total.'))return;
  await post('/dash/remove-all');loadDash();toast('Removed','ok');
});
$('markall').addEventListener('click',async function(){
  if(!needPw())return;
  if(!confirm('Mark every link in this list as posted?'))return;
  await post('/dash/mark-all');loadDash();toast('All marked as posted','ok');
});

/* ---------- queue ---------- */
var qInfo=null,qOffset=0,qDueTimer=null;
function pad2(n){return (n<10?'0':'')+n}
function fmtLeft(ms){var t=Math.max(0,Math.floor(ms/1000));return pad2(Math.floor(t/3600))+':'+pad2(Math.floor((t%3600)/60))+':'+pad2(t%60)}
function setTimer(g){qInfo=g;qOffset=g.serverNow-Date.now();var a=g.accounts||[];$('qacc').textContent=a.length?('Posts to '+a.length+' account'+(a.length===1?'':'s')+': '+a.map(function(n){return '@'+n}).join(', ')):'No accounts in this channel yet';var fq=$('qfree');if(g.freeMB===null||g.freeMB===undefined){fq.textContent=''}else{fq.textContent='Storage free: '+g.freeMB+' MB'+(g.freeMB<150?' (low)':'');fq.style.color=g.freeMB<150?'#d92d20':''}drawTimer()}
function drawTimer(){
  var tl=$('qtl'),tt=$('qtt'),ts=$('qts');
  if(!qInfo){return}
  var s=qInfo.sched||{state:'off'};
  if(qInfo.running){tl.textContent='Posting now';tt.textContent='...';ts.textContent='This takes a few minutes';return}
  if(s.state==='off'){tl.textContent='Daily posting is off';tt.textContent='--:--:--';ts.textContent='Turn it on and tap Save to start';return}
  var left=s.nextAt-(Date.now()+qOffset);
  if(s.state==='due'||left<=0){
    tl.textContent='Posting any moment';tt.textContent='00:00:00';ts.textContent='Video '+s.index+' of '+s.total+' for today';
    if(!qDueTimer){qDueTimer=setTimeout(function(){qDueTimer=null;if(pw.value)refreshQueue()},10000)}
    return;
  }
  tt.textContent=fmtLeft(left);
  tl.textContent='Next video in';
  ts.textContent='Video '+s.index+' of '+s.total+(s.day?' - '+s.day+' at '+s.at:'');
}
setInterval(drawTimer,1000);
async function refreshQueue(){
  try{
    var g=await post('/queue/get');
    if(g.error)return;
    qstatus.textContent=(g.running?'Working... ':'')+(g.lastStatus||'No posts yet.')+' ('+g.postedCount+' posted so far)';
    setTimer(g);
  }catch(err){}
}
setInterval(function(){if(currentTab==='queue'&&pw.value)refreshQueue()},30000);
function syncGap(){qgapbox.style.display=qper.value==='1'?'none':'block'}
qper.addEventListener('change',syncGap);syncGap();
async function loadQueueList(){
  var card=$('qlistcard');card.style.display='block';qlist.textContent='Loading videos...';
  try{
    var j=await post('/queue/list');
    qlist.innerHTML='';
    if(j.error){qlist.appendChild(el('div','line bad-t',j.error));return}
    if(!j.items.length){qlist.appendChild(el('div','empty','No videos found in that folder.'));return}
    j.items.forEach(function(it){
      qlist.appendChild(el('div','line'+(it.next?' ok-t':''),it.name+' - '+it.state+(it.next?' (next)':'')));
    });
  }catch(err){qlist.textContent='Could not load the list. Try again.'}
}
async function loadQueue(){
  if(!needPw())return;
  try{
    var g=await post('/queue/get');
    if(g.error){toast(g.error,'bad');return}
    qfolder.value=g.folderId?('https://drive.google.com/drive/folders/'+g.folderId):'';
    qtime.value=g.time;qcap.value=g.caption;qon.checked=g.enabled;qper.value=String(g.perDay);qgap.value=String(g.gap);$('qstart').checked=!!g.startToday;syncGap();
    qmsg.innerHTML='';
    if(!g.configured)qmsg.appendChild(el('div','notice warn','DRIVE_API_KEY is not set in Railway yet.'));
    if(!g.persistent)qmsg.appendChild(el('div','notice warn','No permanent storage (DATA_DIR is not set). After a redeploy the queue would start over and repost old videos.'));
    qstatus.textContent=(g.running?'Working... ':'')+(g.lastStatus||'No posts yet.')+' ('+g.postedCount+' posted so far)';
    setTimer(g);
    if(g.folderId&&g.configured)loadQueueList();else $('qlistcard').style.display='none';
  }catch(err){toast('Could not load the queue. Try again.','bad')}
}
$('qsave').addEventListener('click',async function(){
  if(!needPw())return;
  try{
    var j=await post('/queue/save',{folder:qfolder.value,time:qtime.value,perDay:qper.value,gap:qgap.value,caption:qcap.value,enabled:qon.checked?'1':'0',startToday:$('qstart').checked?'1':'0',tz:Intl.DateTimeFormat().resolvedOptions().timeZone});
    if(j.error){toast(j.error,'bad');return}
    await loadQueue();
    var msg='Saved';
    if(j.startsNow)msg='Saved. Starting today, within a minute.';
    else if(j.sched&&(j.sched.state==='waiting'||j.sched.state==='next_day'))msg='Saved. Next video '+j.sched.day+' at '+j.sched.at+'.';
    toast(msg,'ok');
  }catch(err){toast('Could not save. Try again.','bad')}
});
$('qskip').addEventListener('click',async function(){
  if(!needPw())return;
  if(!confirm('Skip the videos still waiting today?'))return;
  try{
    var j=await post('/queue/skip-today');
    if(j.error){toast(j.error,'bad');return}
    var m='Skipped.';
    if(j.sched&&j.sched.day)m+=' Next video '+j.sched.day+' at '+j.sched.at+'.';
    toast(m,'ok');refreshQueue();
  }catch(err){toast('Could not skip. Try again.','bad')}
});
$('qnow').addEventListener('click',async function(){
  if(!needPw())return;
  if(!confirm("Post the next video from this channel's queue now?"))return;
  try{
    var j=await post('/queue/run-now');
    if(j.error){toast(j.error,'bad');return}
    toast('Started. It takes a few minutes. Reopen this tab to see the result.','ok');
  }catch(err){toast('Could not start. Try again.','bad')}
});

/* ---------- accounts ---------- */
async function loadAccounts(){
  if(!needPw())return;
  try{
    var j=await post('/accounts/list');
    acc.innerHTML='';
    if(j.error){acc.textContent=j.error;return}
    if(!j.items.length){acc.appendChild(el('div','empty','No accounts in this channel yet.'));return}
    j.items.forEach(function(it){
      var row=el('div','row line');
      row.appendChild(el('div','grow','@'+it.name+(it.source==='env'?'  (set in Railway)':'')));
      var mv=el('button','btn sm','Move');mv.type='button';
      mv.addEventListener('click',function(){
        var others=chanList.filter(function(c){return c.id!==chan.value});
        if(!others.length){toast('Create another channel first','bad');return}
        row.innerHTML='';
        row.appendChild(el('div','grow','@'+it.name+' to:'));
        var sel=el('select','in');sel.style.width='auto';sel.style.padding='6px 8px';sel.style.fontSize='14px';
        others.forEach(function(c){var o=el('option','',c.name);o.value=c.id;sel.appendChild(o)});
        row.appendChild(sel);
        var go=el('button','btn sm ok','Move');go.type='button';
        go.addEventListener('click',async function(){
          var r=await post('/accounts/move',{id:it.id,to:sel.value});
          if(r.error){toast(r.error,'bad');return}
          toast('Moved','ok');loadAccounts();loadChannels(true);
        });
        var no=el('button','btn sm','Cancel');no.type='button';
        no.addEventListener('click',loadAccounts);
        row.appendChild(go);row.appendChild(no);
      });
      row.appendChild(mv);
      if(it.source==='connected'){
        var c=el('button','btn sm danger','Remove');c.type='button';
        c.addEventListener('click',async function(){
          if(!confirm('Remove '+it.name+' from this site?'))return;
          await post('/accounts/remove',{id:it.id});
          loadAccounts();loadChannels(true);
        });
        row.appendChild(c);
      }
      acc.appendChild(row);
    });
  }catch(err){acc.textContent='Could not load. Try again.'}
}
$('connect').addEventListener('click',async function(){
  if(!needPw())return;
  try{localStorage.setItem('chan',chan.value)}catch(e){}
  toast('Opening Instagram login...');
  try{
    var j=await post('/connect/start');
    if(j.error){toast(j.error,'bad');return}
    window.location.href=j.url;
  }catch(err){toast('Could not start. Try again.','bad')}
});

/* ---------- scheduled ---------- */
async function loadScheduled(){
  if(!needPw())return;
  try{
    var j=await post('/scheduled/list');
    sch.innerHTML='';
    if(j.error){sch.textContent=j.error;return}
    if(!j.items.length){sch.appendChild(el('div','empty','No scheduled posts.'));return}
    j.items.forEach(function(it){
      var row=el('div','row line');
      row.appendChild(el('div','grow',(it.isVideo?'Video':'Photo')+' - '+new Date(it.runAt).toLocaleString([],{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'})+(it.caption?' - '+it.caption:'')));
      var c=el('button','btn sm danger','Cancel');c.type='button';
      c.addEventListener('click',async function(){await post('/scheduled/cancel',{id:it.id});loadScheduled()});
      row.appendChild(c);
      sch.appendChild(row);
    });
  }catch(err){sch.textContent='Could not load. Try again.'}
}

/* ---------- after the Instagram login redirect ---------- */
(function(){
  var p=new URLSearchParams(location.search),c=p.get('connect');
  if(!c)return;
  var n=parseInt(p.get('n')||'0',10),skip=parseInt(p.get('skip')||'0',10),who=p.get('who')||'';
  var msgs={
    ok:['Added '+n+' new account'+(n===1?'':'s')+'.'+(skip>0?' '+skip+' already existed and stayed in their own channel.':'')+' Enter your password and tap Unlock.','ok'],
    dup_other:['Already added: '+who+'. An account can only be in one channel. Use Move in the Accounts tab to change it.','bad'],
    dup_here:['Those accounts are already in this channel: '+who+'.','bad'],
    cancelled:['Connecting was cancelled.','bad'],
    expired:['That connect attempt expired. Try again.','bad'],
    none:['No Instagram account was shared. Choose an account in the login window and try again.','bad'],
    failed:['Could not connect. Please try again.','bad']
  };
  var m=msgs[c];
  showTab('accounts');
  if(m)toast(m[0],m[1]);
  history.replaceState(null,'','/');
})();
</script>
</body></html>`);
});

cleanupFiles(true);
setInterval(() => cleanupFiles(false), 15 * 60 * 1000);

const port = process.env.PORT || 3000;
app.listen(port, () => console.log('Running on port ' + port));
