const express = require('express');
const multer = require('multer');
const sharp = require('sharp');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();

const UPLOADS = path.join(__dirname, 'uploads');
const TMP = path.join(__dirname, 'tmp');
fs.mkdirSync(UPLOADS, { recursive: true });
fs.mkdirSync(TMP, { recursive: true });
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
const jobs = new Map();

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

async function postToAccount(acc, mediaUrl, caption, isVideo) {
  const params = isVideo
    ? { media_type: 'REELS', video_url: mediaUrl, caption, share_to_feed: 'true', access_token: acc.token }
    : { image_url: mediaUrl, caption, access_token: acc.token };
  const container = await igPost(`/${acc.id}/media`, params);
  await waitUntilReady(container.id, acc.token, isVideo ? 60 : 15, isVideo ? 5000 : 2000);
  await igPost(`/${acc.id}/media_publish`, {
    creation_id: container.id,
    access_token: acc.token,
  });
}

async function runJob(id, file, isVideo, caption) {
  const job = jobs.get(id);
  let name;
  if (isVideo) {
    const ext = path.extname(file.originalname).toLowerCase() === '.mov' ? '.mov' : '.mp4';
    name = crypto.randomBytes(8).toString('hex') + ext;
    fs.renameSync(file.path, path.join(UPLOADS, name));
  } else {
    name = crypto.randomBytes(8).toString('hex') + '.jpg';
    try {
      await sharp(file.path).rotate().jpeg({ quality: 90 }).toFile(path.join(UPLOADS, name));
    } catch (e) {
      fs.unlink(file.path, () => {});
      job.done = true;
      job.error = 'That file is not a valid image';
      return;
    }
    fs.unlink(file.path, () => {});
  }

  const mediaUrl = `${PUBLIC_URL}/uploads/${name}`;
  for (const acc of ACCOUNTS) {
    job.note = 'Posting to ' + acc.name + '...';
    try {
      await postToAccount(acc, mediaUrl, caption, isVideo);
      job.results.push({ account: acc.name, ok: true });
    } catch (e) {
      job.results.push({ account: acc.name, ok: false, error: e.message });
    }
  }
  job.done = true;
  setTimeout(() => fs.unlink(path.join(UPLOADS, name), () => {}), 30 * 60 * 1000);
}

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
  (req, res) => {
    const fail = (code, msg) => {
      if (req.file) fs.unlink(req.file.path, () => {});
      return res.status(code).json({ error: msg });
    };
    if (!PASSWORD || req.body.password !== PASSWORD) return fail(401, 'Wrong password');
    if (!req.file) return fail(400, 'Please choose a photo or video');
    if (!PUBLIC_URL) return fail(500, 'PUBLIC_URL is not set');

    const isVideo = req.file.mimetype.startsWith('video/');
    const isImage = req.file.mimetype.startsWith('image/');
    if (!isVideo && !isImage) return fail(400, 'Please choose a photo or a video');

    const id = crypto.randomBytes(6).toString('hex');
    jobs.set(id, { done: false, results: [], note: 'Preparing...' });
    res.json({ jobId: id });

    runJob(id, req.file, isVideo, req.body.caption || '').catch((e) => {
      const j = jobs.get(id);
      if (j) {
        j.done = true;
        j.error = e.message;
      }
    });
    setTimeout(() => jobs.delete(id), 60 * 60 * 1000);
  }
);

app.get('/status/:id', (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) return res.status(404).json({ error: 'Job not found' });
  res.json(job);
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
  #out div{padding:8px 0}
  .ok{color:#0a7a2f}.bad{color:#b00020}
  #pv img,#pv video{max-width:100%;border-radius:8px;margin-bottom:10px}
  small{color:#555}
</style></head><body>
<h1>Post to all accounts</h1>
<form id="f">
  <label>Password</label>
  <input type="password" name="password" required>
  <label>Photo or video</label>
  <input type="file" name="media" accept="image/*,video/*" required>
  <small>Videos are posted as Reels. Use MP4 (up to 300 MB).</small>
  <div id="pv"></div>
  <label>Caption</label>
  <textarea name="caption" rows="4"></textarea>
  <button id="b">Post now</button>
</form>
<div id="out"></div>
<script>
var f=document.getElementById('f'),out=document.getElementById('out'),b=document.getElementById('b'),pv=document.getElementById('pv');
function sleep(ms){return new Promise(function(r){setTimeout(r,ms)})}
function show(msg,cls){out.innerHTML='';var d=document.createElement('div');if(cls)d.className=cls;d.textContent=msg;out.appendChild(d)}
f.media.addEventListener('change',function(){
  pv.innerHTML='';
  var x=f.media.files[0];if(!x)return;
  var el=document.createElement(x.type.indexOf('video')===0?'video':'img');
  el.src=URL.createObjectURL(x);
  if(el.tagName==='VIDEO'){el.controls=true;el.muted=true}
  pv.appendChild(el);
});
f.addEventListener('submit',async function(e){
  e.preventDefault();b.disabled=true;show('Uploading, please wait...');
  try{
    var r=await fetch('/post',{method:'POST',body:new FormData(f)});
    var j=await r.json();
    if(j.error){show(j.error,'bad');b.disabled=false;return}
    var s;
    while(true){
      await sleep(3000);
      var rs=await fetch('/status/'+j.jobId);
      s=await rs.json();
      if(s.error&&!s.results){show(s.error,'bad');break}
      if(s.done)break;
      show(s.note||'Working...');
    }
    out.innerHTML='';
    if(s.error){show(s.error,'bad')}
    else{s.results.forEach(function(x){var d=document.createElement('div');d.className=x.ok?'ok':'bad';d.textContent=x.account+': '+(x.ok?'posted':'failed - '+x.error);out.appendChild(d)})}
  }catch(err){show('Something went wrong. Try again.','bad')}
  b.disabled=false;
});
</script>
</body></html>`);
});

const port = process.env.PORT || 3000;
app.listen(port, () => console.log('Running on port ' + port));
