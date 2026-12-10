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
  const saved = JSON.parse(fs.readFileSync(CHANNELS_FILE, 'utf8'));
  if (Array.isArray(saved) && saved.length) channels = saved;
} catch (e) {
  /* first run */
}
if (!channels.some((c) => c.id === 'main')) channels.unshift({ id: 'main', name: 'Main' });
function saveChannels() {
  try {
    fs.writeFileSync(CHANNELS_FILE, JSON.stringify(channels));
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
    connected = JSON.parse(decrypt(fs.readFileSync(ACCOUNTS_FILE, 'utf8')));
  }
} catch (e) {
  console.error('Could not read saved accounts');
}
function saveConnected() {
  if (!META_APP_SECRET) return;
  try {
    fs.writeFileSync(ACCOUNTS_FILE, encrypt(JSON.stringify(connected)));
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

// ---------- posted links (the Instagram link of every post, per channel) ----------
const LINKS_FILE = path.join(DATA, 'links.json');
let links = [];
try {
  links = JSON.parse(fs.readFileSync(LINKS_FILE, 'utf8'));
} catch (e) {
  /* no links yet */
}
function saveLinks() {
  if (links.length > 5000) links = links.slice(-5000);
  try {
    fs.writeFileSync(LINKS_FILE, JSON.stringify(links));
  } catch (e) {
    console.error('Could not save links');
  }
}
function addLink(entry) {
  links.push({ id: crypto.randomBytes(6).toString('hex'), submitted: false, at: new Date().toISOString(), ...entry });
  saveLinks();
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
    fs.writeFileSync(JOBS_FILE, JSON.stringify(list));
  } catch (e) {
    console.error('Could not save scheduled posts');
  }
}

function loadScheduled() {
  try {
    const list = JSON.parse(fs.readFileSync(JOBS_FILE, 'utf8'));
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
  setTimeout(() => fs.unlink(path.join(UPLOADS, job.name), () => {}), 30 * 60 * 1000);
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
const defaultQueue = () => ({ enabled: false, folderId: '', time: '09:00', tz: 'UTC', caption: '', posted: [], lastRunDate: '', lastStatus: '', perDay: 1, gap: 120, cycleDate: '', cycleCount: 0, lastPostAt: 0 });
let queues = {};
try {
  queues = JSON.parse(fs.readFileSync(QUEUES_FILE, 'utf8'));
} catch (e) {
  try {
    queues = { main: { ...defaultQueue(), ...JSON.parse(fs.readFileSync(OLD_QUEUE_FILE, 'utf8')) } };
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
function prevDate(d) {
  const t = new Date(d + 'T00:00:00Z');
  t.setUTCDate(t.getUTCDate() - 1);
  return t.toISOString().slice(0, 10);
}
function saveQueues() {
  try {
    fs.writeFileSync(QUEUES_FILE, JSON.stringify(queues));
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

function nowIn(tz) {
  try {
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone: tz,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(new Date());
    const g = (t) => parts.find((p) => p.type === t).value;
    return { date: g('year') + '-' + g('month') + '-' + g('day'), time: g('hour') + ':' + g('minute') };
  } catch (e) {
    const d = new Date().toISOString();
    return { date: d.slice(0, 10), time: d.slice(11, 16) };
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

async function downloadDriveFile(f) {
  const ext = path.extname(f.name).toLowerCase() === '.mov' ? '.mov' : '.mp4';
  const name = crypto.randomBytes(8).toString('hex') + ext;
  const r = await fetch(
    'https://www.googleapis.com/drive/v3/files/' + encodeURIComponent(f.id) + '?alt=media&key=' + encodeURIComponent(DRIVE_API_KEY)
  );
  if (!r.ok || !r.body) {
    throw new Error('Could not download "' + f.name + '" from Google Drive. Check the folder is shared with anyone who has the link.');
  }
  await pipeline(Readable.fromWeb(r.body), fs.createWriteStream(path.join(UPLOADS, name)));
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
  links = links.filter((l) => l.channel !== c.id);
  saveLinks();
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
      note: scheduled
