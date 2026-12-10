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

// DATA_DIR can point at a Railway volume so accounts, schedules and the queue survive redeploys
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
function getAccounts() {
  const map = new Map();
  ENV_ACCOUNTS.forEach((a) => map.set(String(a.id), { ...a, id: String(a.id), source: 'env' }));
  connected.forEach((a) => map.set(String(a.id), { ...a, source: 'connected' }));
  return [...map.values()];
}

// ---------- jobs (immediate and scheduled) ----------
const jobs = new Map();
const JOBS_FILE = path.join(DATA, 'jobs.json');

function saveScheduled() {
  const list = [];
  for (const j of jobs.values()) {
    if (j.status === 'scheduled') {
      list.push({ id: j.id, name: j.name, isVideo: j.isVideo, caption: j.caption, runAt: j.runAt });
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
        jobs.set(s.id, { ...s, status: 'scheduled', done: false, results: [], note: 'Scheduled' });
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
  return getPermalink(published.id, acc.token);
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
  for (const acc of getAccounts()) {
    job.note = 'Posting to ' + acc.name + '...';
    try {
      const link = await postToAccount(acc, mediaUrl, job.caption, job.isVideo);
      job.results.push({ account: acc.name, ok: true, link });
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

// ---------- daily video queue (Google Drive folder) ----------
const QUEUE_FILE = path.join(DATA, 'queue.json');
let queue = { enabled: false, folderId: '', time: '09:00', tz: 'UTC', caption: '', posted: [], lastRunDate: '', lastStatus: '' };
try {
  queue = { ...queue, ...JSON.parse(fs.readFileSync(QUEUE_FILE, 'utf8')) };
} catch (e) {
  /* no saved queue yet */
}
function saveQueue() {
  try {
    fs.writeFileSync(QUEUE_FILE, JSON.stringify(queue));
  } catch (e) {
    console.error('Could not save queue');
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

async function listDriveVideos() {
  if (!DRIVE_API_KEY) throw new Error('DRIVE_API_KEY is not set in Railway');
  if (!queue.folderId) throw new Error('Add your Google Drive folder first');
  const params = new URLSearchParams({
    q: "'" + queue.folderId + "' in parents and trashed=false and mimeType contains 'video/'",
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

function videoState(f) {
  if (queue.posted.some((p) => p.id === f.id)) return 'posted';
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

let queueRunning = false;
async function runQueueOnce() {
  if (queueRunning) return;
  queueRunning = true;
  try {
    if (!getAccounts().length) throw new Error('No Instagram accounts are connected');
    if (!PUBLIC_URL) throw new Error('PUBLIC_URL is not set');
    const files = await listDriveVideos();
    const next = files.find((f) => videoState(f) === 'waiting');
    if (!next) {
      queue.lastStatus = 'Queue is empty: every video has been posted.';
      saveQueue();
      return;
    }
    queue.lastStatus = 'Posting "' + next.name + '"...';
    const name = await downloadDriveFile(next);
    const caption = (queue.caption || '').replace(/\{name\}/g, next.name.replace(/\.[^.]+$/, ''));
    const job = {
      id: crypto.randomBytes(6).toString('hex'),
      name,
      isVideo: true,
      caption,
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
      queue.posted.push({ id: next.id, name: next.name, at: new Date().toISOString(), ok, total: job.results.length });
      queue.lastStatus = 'Posted "' + next.name + '" to ' + ok + ' of ' + job.results.length + ' accounts.';
    } else {
      const why = (job.results[0] && job.results[0].error) || 'unknown error';
      queue.lastStatus = 'Could not post "' + next.name + '": ' + why + ' It will be tried again next time.';
    }
    saveQueue();
  } catch (e) {
    queue.lastStatus = 'Problem: ' + e.message;
    saveQueue();
  } finally {
    queueRunning = false;
  }
}

// Once a minute: if daily posting is on, the time has passed and nothing has run today, post the next video
setInterval(() => {
  if (!queue.enabled || queueRunning) return;
  const n = nowIn(queue.tz);
  if (n.time >= queue.time && queue.lastRunDate !== n.date) {
    queue.lastRunDate = n.date;
    saveQueue();
    runQueueOnce();
  }
}, 60 * 1000);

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
    if (!req.file) return fail(400, 'Please choose a photo or video');
    if (!PUBLIC_URL) return fail(500, 'PUBLIC_URL is not set');
    if (!getAccounts().length) return fail(400, 'No accounts yet. Connect an account first.');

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
  const items = [...jobs.values()]
    .filter((j) => j.status === 'scheduled')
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

// ---------- routes: daily queue ----------
app.post('/queue/get', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  res.json({
    configured: Boolean(DRIVE_API_KEY),
    persistent: Boolean(process.env.DATA_DIR),
    enabled: queue.enabled,
    folderId: queue.folderId,
    time: queue.time,
    caption: queue.caption,
    lastStatus: queue.lastStatus,
    postedCount: queue.posted.length,
    running: queueRunning,
  });
});

app.post('/queue/save', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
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

  if (folderId !== queue.folderId) queue.posted = []; // new folder means a new queue
  queue.folderId = folderId;
  queue.time = time;
  queue.tz = tz;
  queue.caption = String(req.body.caption || '').slice(0, 2000);
  queue.enabled = req.body.enabled === '1';

  // If the chosen time has already passed today, wait until tomorrow instead of posting immediately
  const n = nowIn(tz);
  if (n.time >= time) queue.lastRunDate = n.date;
  saveQueue();
  res.json({ ok: true });
});

app.post('/queue/list', async (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  try {
    const files = await listDriveVideos();
    let nextMarked = false;
    const items = files.map((f) => {
      const state = videoState(f);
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
  if (queueRunning) return res.status(409).json({ error: 'A queue post is already running' });
  res.json({ ok: true });
  runQueueOnce();
});

// ---------- routes: accounts and Connect button ----------
const states = new Map();

app.post('/accounts/list', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  // Tokens are never sent to the browser
  res.json({ items: getAccounts().map((a) => ({ id: a.id, name: a.name, source: a.source })) });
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

app.post('/connect/start', (req, res) => {
  if (!authed(req.body.password)) return res.status(401).json({ error: 'Wrong password' });
  if (!META_APP_ID || !META_APP_SECRET || !IG_CONFIG_ID || !PUBLIC_URL) {
    return res.status(500).json({
      error: 'Connect is not set up yet. Add META_APP_ID, META_APP_SECRET and IG_CONFIG_ID in Railway.',
    });
  }
  const state = crypto.randomBytes(16).toString('hex');
  states.set(state, Date.now() + 10 * 60 * 1000);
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
  const expires = states.get(state);
  states.delete(state);
  if (!expires || expires < Date.now()) return res.redirect('/?connect=expired');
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

    list.forEach((a) => {
      const entry = { id: String(a.id), name: a.username || String(a.id), token };
      const i = connected.findIndex((c) => String(c.id) === entry.id);
      if (i >= 0) connected[i] = entry;
      else connected.push(entry);
    });
    saveConnected();
    res.redirect('/?connect=ok&n=' + list.length);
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
<title>Postonce</title>
<style>
  body{font-family:system-ui,sans-serif;max-width:480px;margin:0 auto;padding:20px;background:#fafafa;color:#111}
  h1{font-size:22px}
  h2{font-size:18px;margin-top:0}
  input,textarea,button{width:100%;box-sizing:border-box;font-size:16px;padding:12px;margin:6px 0 14px;border:1px solid #ccc;border-radius:8px}
  button{background:#0866ff;color:#fff;border:0;font-weight:600}
  button:disabled{opacity:.5}
  button.alt{background:#fff;color:#0866ff;border:1px solid #0866ff;margin:6px 0}
  button.small{width:auto;padding:6px 12px;margin:0 0 0 8px;font-size:14px;background:#b00020}
  #out div,#sch div,#acc div,#qlist div{padding:8px 0}
  .ok{color:#0a7a2f}.bad{color:#b00020}
  #pv img,#pv video{max-width:100%;border-radius:8px;margin-bottom:10px}
  small{color:#555}
  a{color:#0866ff}
  hr{margin:24px 0;border:0;border-top:1px solid #ddd}
  .row{display:flex;gap:8px;align-items:center;margin:6px 0 14px}
  .row input{width:auto;margin:0}
</style></head><body>
<h1>Post to all accounts</h1>
<form id="f">
  <label>Password</label>
  <input type="password" name="password" id="pw" required>
  <label>Photo or video</label>
  <input type="file" name="media" accept="image/*,video/*" required>
  <small>Videos are posted as Reels. Use MP4 (up to 300 MB).</small>
  <div id="pv"></div>
  <label>Caption</label>
  <textarea name="caption" rows="4"></textarea>
  <label>Schedule (optional)</label>
  <input type="datetime-local" id="when">
  <small>Leave empty to post right now. Time is in your device's time zone.</small>
  <button id="b">Post now</button>
</form>
<div id="out"></div>
<hr>
<h2>Daily video queue</h2>
<small>Posts one video a day from a Google Drive folder, in file-name order, to all accounts.</small>
<button class="alt" id="qload" type="button">Load queue</button>
<div id="qmsg"></div>
<div id="qbox" style="display:none">
  <label>Google Drive folder link</label>
  <input id="qfolder" placeholder="https://drive.google.com/drive/folders/...">
  <label>Post every day at</label>
  <input type="time" id="qtime" value="09:00">
  <label>Caption (write {name} to use the file name)</label>
  <textarea id="qcap" rows="3"></textarea>
  <div class="row"><input type="checkbox" id="qon"><label for="qon">Daily posting is on</label></div>
  <button id="qsave" type="button">Save queue settings</button>
  <button class="alt" id="qnow" type="button">Post next video now</button>
  <div id="qstatus"></div>
  <div id="qlist"></div>
</div>
<hr>
<h2>Accounts</h2>
<small>Enter your password above first.</small>
<button class="alt" id="connect" type="button">Connect Instagram account</button>
<button class="alt" id="showacc" type="button">Show accounts</button>
<div id="accmsg"></div>
<div id="acc"></div>
<hr>
<h2>Scheduled posts</h2>
<button class="alt" id="showsch" type="button">Show scheduled posts</button>
<div id="sch"></div>
<script>
var f=document.getElementById('f'),out=document.getElementById('out'),b=document.getElementById('b'),pv=document.getElementById('pv'),pw=document.getElementById('pw'),when=document.getElementById('when'),sch=document.getElementById('sch'),acc=document.getElementById('acc'),accmsg=document.getElementById('accmsg');
var qmsg=document.getElementById('qmsg'),qbox=document.getElementById('qbox'),qfolder=document.getElementById('qfolder'),qtime=document.getElementById('qtime'),qcap=document.getElementById('qcap'),qon=document.getElementById('qon'),qstatus=document.getElementById('qstatus'),qlist=document.getElementById('qlist');
function sleep(ms){return new Promise(function(r){setTimeout(r,ms)})}
function line(msg,cls){var d=document.createElement('div');if(cls)d.className=cls;d.textContent=msg;out.appendChild(d)}
function show(msg,cls){out.innerHTML='';line(msg,cls)}
function post(url,data){return fetch(url,{method:'POST',body:new URLSearchParams(data)}).then(function(r){return r.json()})}
function qsay(msg,cls){qmsg.textContent=msg;qmsg.className=cls||''}
f.media.addEventListener('change',function(){
  pv.innerHTML='';
  var x=f.media.files[0];if(!x)return;
  var el=document.createElement(x.type.indexOf('video')===0?'video':'img');
  el.src=URL.createObjectURL(x);
  if(el.tagName==='VIDEO'){el.controls=true;el.muted=true}
  pv.appendChild(el);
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
function renderResults(s){
  out.innerHTML='';
  s.results.forEach(function(x){
    var d=document.createElement('div');d.className=x.ok?'ok':'bad';
    d.textContent=x.account+': '+(x.ok?'posted':'failed - '+x.error);
    if(x.ok&&x.link&&x.link.indexOf('https://')===0){
      d.appendChild(document.createTextNode(' - '));
      var a=document.createElement('a');a.href=x.link;a.target='_blank';a.rel='noopener';a.textContent='View post';
      d.appendChild(a);
    }
    out.appendChild(d);
  });
  if(!s.done&&s.note)line(s.note);
}
f.addEventListener('submit',async function(e){
  e.preventDefault();b.disabled=true;show('Uploading... 0%');
  var fd=new FormData(f);
  if(when.value)fd.append('scheduleAt',new Date(when.value).toISOString());
  var j;
  try{
    j=await upload(fd,function(p){show('Uploading... '+p+'%')});
  }catch(err){
    show('Upload interrupted. Keep the screen on and stay on this page, use Wi-Fi if you can, then tap the button again.','bad');
    b.disabled=false;return;
  }
  if(j.error){show(j.error,'bad');b.disabled=false;return}
  if(j.scheduled){
    show('Scheduled. It will post by itself at the chosen time. Use "Show scheduled posts" to check or cancel it.','ok');
    b.disabled=false;loadScheduled();return;
  }
  var fails=0,s;
  while(true){
    await sleep(3000);
    try{
      var rs=await fetch('/status/'+j.jobId);
      if(rs.status===404){show('Lost track of this post (the server may have restarted). Check your Instagram accounts before trying again.','bad');break}
      s=await rs.json();fails=0;
    }catch(err){
      fails++;
      if(fails>=10){show('Connection lost. Your post may still be going out. Check Instagram before trying again.','bad');break}
      line('Connection unstable, still checking...');continue;
    }
    renderResults(s);
    if(s.done){if(s.error)line(s.error,'bad');break}
  }
  b.disabled=false;
});
async function loadScheduled(){
  if(!pw.value){sch.textContent='Enter your password above first.';return}
  sch.textContent='Loading...';
  try{
    var j=await post('/scheduled/list',{password:pw.value});
    sch.innerHTML='';
    if(j.error){sch.textContent=j.error;return}
    if(!j.items.length){sch.textContent='No scheduled posts.';return}
    j.items.forEach(function(it){
      var d=document.createElement('div');
      d.textContent=(it.isVideo?'Video':'Photo')+' - '+new Date(it.runAt).toLocaleString()+' - '+it.caption+' ';
      var c=document.createElement('button');c.type='button';c.className='small';c.textContent='Cancel';
      c.addEventListener('click',async function(){
        await post('/scheduled/cancel',{password:pw.value,id:it.id});
        loadScheduled();
      });
      d.appendChild(c);sch.appendChild(d);
    });
  }catch(err){sch.textContent='Could not load. Try again.'}
}
async function loadQueueList(){
  qlist.textContent='Loading videos...';
  try{
    var j=await post('/queue/list',{password:pw.value});
    qlist.innerHTML='';
    if(j.error){qlist.textContent=j.error;qlist.className='bad';return}
    qlist.className='';
    if(!j.items.length){qlist.textContent='No videos found in that folder.';return}
    j.items.forEach(function(it){
      var d=document.createElement('div');
      d.textContent=it.name+' - '+it.state+(it.next?' (next)':'');
      if(it.next)d.className='ok';
      qlist.appendChild(d);
    });
  }catch(err){qlist.textContent='Could not load the list. Try again.'}
}
async function loadQueue(){
  if(!pw.value){qsay('Enter your password above first.','bad');return}
  qsay('Loading...');
  try{
    var g=await post('/queue/get',{password:pw.value});
    if(g.error){qsay(g.error,'bad');return}
    qbox.style.display='block';
    qfolder.value=g.folderId?('https://drive.google.com/drive/folders/'+g.folderId):'';
    qtime.value=g.time;qcap.value=g.caption;qon.checked=g.enabled;
    var notes=[];
    if(!g.configured)notes.push('DRIVE_API_KEY is not set in Railway yet.');
    if(!g.persistent)notes.push('Warning: no permanent storage (DATA_DIR is not set). After a redeploy the queue would start over and repost old videos.');
    qsay(notes.join(' '),notes.length?'bad':'');
    qstatus.textContent=(g.running?'Working... ':'')+(g.lastStatus||'No posts yet.')+' ('+g.postedCount+' posted so far)';
    if(g.folderId&&g.configured)loadQueueList();
  }catch(err){qsay('Could not load. Try again.','bad')}
}
document.getElementById('qload').addEventListener('click',loadQueue);
document.getElementById('qsave').addEventListener('click',async function(){
  try{
    var j=await post('/queue/save',{password:pw.value,folder:qfolder.value,time:qtime.value,caption:qcap.value,enabled:qon.checked?'1':'0',tz:Intl.DateTimeFormat().resolvedOptions().timeZone});
    if(j.error){qsay(j.error,'bad');return}
    await loadQueue();
    qsay('Saved.','ok');
  }catch(err){qsay('Could not save. Try again.','bad')}
});
document.getElementById('qnow').addEventListener('click',async function(){
  if(!confirm('Post the next video from the queue to all accounts now?'))return;
  try{
    var j=await post('/queue/run-now',{password:pw.value});
    if(j.error){qsay(j.error,'bad');return}
    qsay('Started. A video takes a few minutes. Tap Load queue again to see the result.','ok');
  }catch(err){qsay('Could not start. Try again.','bad')}
});
async function loadAccounts(){
  if(!pw.value){acc.textContent='Enter your password above first.';return}
  acc.textContent='Loading...';
  try{
    var j=await post('/accounts/list',{password:pw.value});
    acc.innerHTML='';
    if(j.error){acc.textContent=j.error;return}
    if(!j.items.length){acc.textContent='No accounts yet. Tap Connect Instagram account.';return}
    j.items.forEach(function(it){
      var d=document.createElement('div');
      d.textContent=it.name+(it.source==='env'?' (set in Railway)':'')+' ';
      if(it.source==='connected'){
        var c=document.createElement('button');c.type='button';c.className='small';c.textContent='Remove';
        c.addEventListener('click',async function(){
          if(!confirm('Remove '+it.name+' from this site?'))return;
          await post('/accounts/remove',{password:pw.value,id:it.id});
          loadAccounts();
        });
        d.appendChild(c);
      }
      acc.appendChild(d);
    });
  }catch(err){acc.textContent='Could not load. Try again.'}
}
document.getElementById('connect').addEventListener('click',async function(){
  if(!pw.value){accmsg.textContent='Enter your password above first.';return}
  accmsg.textContent='Opening Instagram login...';
  try{
    var j=await post('/connect/start',{password:pw.value});
    if(j.error){accmsg.textContent=j.error;return}
    window.location.href=j.url;
  }catch(err){accmsg.textContent='Could not start. Try again.'}
});
document.getElementById('showacc').addEventListener('click',loadAccounts);
document.getElementById('showsch').addEventListener('click',loadScheduled);
(function(){
  var p=new URLSearchParams(location.search),c=p.get('connect');
  if(!c)return;
  var msgs={
    ok:'Account connected. Enter your password and tap Show accounts to see it.',
    cancelled:'Connecting was cancelled.',
    expired:'That connect attempt expired. Tap Connect again.',
    none:'No Instagram account was shared. In the login window, choose your account and try again.',
    failed:'Could not connect. Please try again.'
  };
  accmsg.textContent=msgs[c]||'';
  accmsg.className=c==='ok'?'ok':'bad';
  history.replaceState(null,'','/');
})();
</script>
</body></html>`);
});

const port = process.env.PORT || 3000;
app.listen(port, () => console.log('Running on port ' + port));
