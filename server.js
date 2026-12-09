const express = require('express');
const multer = require('multer');
const sharp = require('sharp');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();
const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 15 * 1024 * 1024 } });

const UPLOADS = path.join(__dirname, 'uploads');
fs.mkdirSync(UPLOADS, { recursive: true });
app.use('/uploads', express.static(UPLOADS));

// Settings come from environment variables (set them on your host, never in this file)
const PASSWORD = process.env.APP_PASSWORD;
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/$/, '');
let ACCOUNTS = [];
try {
  ACCOUNTS = JSON.parse(process.env.ACCOUNTS || '[]');
} catch (e) {
  console.error('ACCOUNTS is not valid JSON');
}
const API = 'https://graph.instagram.com/v21.0';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function igPost(endpoint, params) {
  const r = await fetch(API + endpoint, { method: 'POST', body: new URLSearchParams(params) });
  const j = await r.json();
  if (!r.ok || j.error) throw new Error((j.error && j.error.message) || 'Instagram API error');
  return j;
}

async function waitUntilReady(containerId, token) {
  for (let i = 0; i < 15; i++) {
    const r = await fetch(`${API}/${containerId}?fields=status_code&access_token=${encodeURIComponent(token)}`);
    const j = await r.json();
    if (j.status_code === 'FINISHED') return;
    if (j.status_code === 'ERROR' || j.status_code === 'EXPIRED') throw new Error('Instagram could not process the image');
    await sleep(2000);
  }
  throw new Error('Timed out waiting for Instagram');
}

async function postToAccount(acc, imageUrl, caption) {
  const container = await igPost(`/${acc.id}/media`, {
    image_url: imageUrl,
    caption,
    access_token: acc.token,
  });
  await waitUntilReady(container.id, acc.token);
  await igPost(`/${acc.id}/media_publish`, {
    creation_id: container.id,
    access_token: acc.token,
  });
}

app.post('/post', upload.single('image'), async (req, res) => {
  if (!PASSWORD || req.body.password !== PASSWORD) {
    return res.status(401).json({ error: 'Wrong password' });
  }
  if (!req.file) return res.status(400).json({ error: 'Please choose an image' });
  if (!PUBLIC_URL) return res.status(500).json({ error: 'PUBLIC_URL is not set' });

  const name = crypto.randomBytes(8).toString('hex') + '.jpg';
  const file = path.join(UPLOADS, name);
  try {
    await sharp(req.file.buffer).rotate().jpeg({ quality: 90 }).toFile(file);
  } catch (e) {
    return res.status(400).json({ error: 'That file is not a valid image' });
  }

  const imageUrl = `${PUBLIC_URL}/uploads/${name}`;
  const caption = req.body.caption || '';
  const results = [];

  for (const acc of ACCOUNTS) {
    try {
      await postToAccount(acc, imageUrl, caption);
      results.push({ account: acc.name, ok: true });
    } catch (e) {
      results.push({ account: acc.name, ok: false, error: e.message });
    }
  }

  setTimeout(() => fs.unlink(file, () => {}), 10 * 60 * 1000);
  res.json({ results });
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
  img{max-width:100%;border-radius:8px;display:none}
</style></head><body>
<h1>Post to all accounts</h1>
<form id="f">
  <label>Password</label>
  <input type="password" name="password" required>
  <label>Photo</label>
  <input type="file" name="image" accept="image/*" required>
  <img id="preview">
  <label>Caption</label>
  <textarea name="caption" rows="4"></textarea>
  <button id="b">Post now</button>
</form>
<div id="out"></div>
<script>
const f=document.getElementById('f'),out=document.getElementById('out'),b=document.getElementById('b'),pv=document.getElementById('preview');
f.image.addEventListener('change',()=>{const x=f.image.files[0];if(x){pv.src=URL.createObjectURL(x);pv.style.display='block'}});
f.addEventListener('submit',async(e)=>{
  e.preventDefault();b.disabled=true;out.textContent='Posting, please wait...';
  try{
    const r=await fetch('/post',{method:'POST',body:new FormData(f)});
    const j=await r.json();
    if(j.error){out.innerHTML='<div class="bad"></div>';out.firstChild.textContent=j.error}
    else{out.innerHTML='';j.results.forEach(x=>{const d=document.createElement('div');d.className=x.ok?'ok':'bad';d.textContent=x.account+': '+(x.ok?'posted':'failed - '+x.error);out.appendChild(d)})}
  }catch(err){out.textContent='Something went wrong. Try again.'}
  b.disabled=false;
});
</script>
</body></html>`);
});

const port = process.env.PORT || 3000;
app.listen(port, () => console.log('Running on port ' + port));
