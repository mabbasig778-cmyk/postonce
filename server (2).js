const express = require('express');
const multer = require('multer');
const sharp = require('sharp');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();
app.use(express.urlencoded({ extended: false }));

const UPLOADS = path.join(__dirname, 'uploads');
const TMP = path.join(__dirname, 'tmp');
const DATA = path.join(__dirname, 'data');
[UPLOADS, TMP, DATA].forEach((d) => fs.mkdirSync(d, { recursive: true }));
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
let ACCOUNTS = [];
try {
  ACCOUNTS = JSON.parse(process.env.ACCOUNTS || '[]');
} catch (e) {
  console.error('ACCOUNTS is not valid JSON');
}
const API = 'https://graph.facebook.com/v21.0';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const authed = (pw) => Boolean(PASSWORD) && pw === PASSWORD;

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
  for (const acc of ACCOUNTS) {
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

// ---------- routes ----------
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

app.get('/', (req, res) => {
  res.send(`<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Postonce</title>
<style>
  body{font-family:system-ui,sans-serif;max-width:480px;margin:0 auto;padding:20px;background:#fafafa;color:#111}
  h1{font-size:22px}
  input,textarea,button{width:100%;box-sizing:border-box;font-size:16px;padding:12px;margin:6px 0 14px;border:1px solid #ccc;border-radius:8px}
  button{background:#0866ff;color:#fff;border:0;font-weight:600}
  button:disabled{opacity:.5}
  button.alt{background:#fff;color:#0866ff;border:1px solid #0866ff}
  button.small{width:auto;padding:6px 12px;margin:0;font-size:14px;background:#b00020}
  #out div,#sch div{padding:8px 0}
  .ok{color:#0a7a2f}.bad{color:#b00020}
  #pv img,#pv video{max-width:100%;border-radius:8px;margin-bottom:10px}
  small{color:#555}
  a{color:#0866ff}
  hr{margin:24px 0;border:0;border-top:1px solid #ddd}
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
<button class="alt" id="showsch" type="button">Show scheduled posts</button>
<div id="sch"></div>
<script>
var f=document.getElementById('f'),out=document.getElementById('out'),b=document.getElementById('b'),pv=document.getElementById('pv'),pw=document.getElementById('pw'),when=document.getElementById('when'),sch=document.getElementById('sch');
function sleep(ms){return new Promise(function(r){setTimeout(r,ms)})}
function line(msg,cls){var d=document.createElement('div');if(cls)d.className=cls;d.textContent=msg;out.appendChild(d)}
function show(msg,cls){out.innerHTML='';line(msg,cls)}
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
    var r=await fetch('/scheduled/list',{method:'POST',body:new URLSearchParams({password:pw.value})});
    var j=await r.json();
    sch.innerHTML='';
    if(j.error){sch.textContent=j.error;return}
    if(!j.items.length){sch.textContent='No scheduled posts.';return}
    j.items.forEach(function(it){
      var d=document.createElement('div');
      d.textContent=(it.isVideo?'Video':'Photo')+' - '+new Date(it.runAt).toLocaleString()+' - '+it.caption+' ';
      var c=document.createElement('button');c.type='button';c.className='small';c.textContent='Cancel';
      c.addEventListener('click',async function(){
        await fetch('/scheduled/cancel',{method:'POST',body:new URLSearchParams({password:pw.value,id:it.id})});
        loadScheduled();
      });
      d.appendChild(c);sch.appendChild(d);
    });
  }catch(err){sch.textContent='Could not load. Try again.'}
}
document.getElementById('showsch').addEventListener('click',loadScheduled);
</script>
</body></html>`);
});

const port = process.env.PORT || 3000;
app.listen(port, () => console.log('Running on port ' + port));
