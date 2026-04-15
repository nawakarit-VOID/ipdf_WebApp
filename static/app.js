  let files = [];
  let ws;

  // ── WebSocket ──
  function connectWS() {
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    ws = new WebSocket(proto + '://' + location.host + '/ws');
    ws.onmessage = e => {
      const msg = JSON.parse(e.data);
      updateProgress(msg);
    };
    ws.onclose = () => setTimeout(connectWS, 1000);
  }
  connectWS();

  // ── Drag & Drop ──
  const dz = document.getElementById('dropzone');
  dz.addEventListener('dragover', e => { e.preventDefault(); dz.classList.add('drag-over'); });
  dz.addEventListener('dragleave', () => dz.classList.remove('drag-over'));
  dz.addEventListener('drop', e => {
    e.preventDefault();
    dz.classList.remove('drag-over');
    addFiles(Array.from(e.dataTransfer.files));
  });
  document.getElementById('fileInput').addEventListener('change', e => {
    addFiles(Array.from(e.target.files));
    e.target.value = '';
  });

  const imageExts = ['jpg','jpeg','png','gif','webp','bmp','tiff','tif'];
  function isImg(name) {
    const ext = name.split('.').pop().toLowerCase();
    return imageExts.includes(ext);
  }

  function addFiles(newFiles) {
    const imgs = newFiles.filter(f => isImg(f.name));
    imgs.forEach(f => {
      if (!files.find(x => x.name === f.name && x.size === f.size)) {
        files.push(f);
      }
    });
    renderTags();
  }

  function removeFile(idx) {
    files.splice(idx, 1);
    renderTags();
  }

  function clearFiles() {
    files = [];
    renderTags();
  }

  function fmtSize(b) {
    if (b < 1024) return b + ' B';
    if (b < 1048576) return (b/1024).toFixed(1) + ' KB';
    return (b/1048576).toFixed(1) + ' MB';
  }

  function renderTags() {
    const container = document.getElementById('fileTags');
    const statsBar = document.getElementById('statsBar');
    const convertBtn = document.getElementById('convertBtn');

    container.innerHTML = '';
    files.forEach((f, i) => {
      const tag = document.createElement('div');
      tag.className = 'file-tag';

      const img = document.createElement('img');
      img.className = 'thumb';
      img.src = URL.createObjectURL(f);

      const name = document.createElement('span');
      name.textContent = f.name.length > 20 ? f.name.slice(0,18) + '…' : f.name;

      const rm = document.createElement('span');
      rm.className = 'rm';
      rm.textContent = '×';
      rm.onclick = (e) => { e.stopPropagation(); removeFile(i); };

      tag.appendChild(img);
      tag.appendChild(name);
      tag.appendChild(rm);
      container.appendChild(tag);
    });

    const total = files.reduce((s,f) => s+f.size, 0);
    document.getElementById('fileCount').textContent = files.length + ' file' + (files.length!==1?'s':'');
    document.getElementById('totalSize').textContent = fmtSize(total);
    statsBar.classList.toggle('visible', files.length > 0);
    convertBtn.disabled = files.length === 0;
  }

  // ── Convert ──
  async function startConvert() {
    if (files.length === 0) return;

    document.getElementById('convertBtn').disabled = true;
    document.getElementById('progressSection').classList.add('visible');
    document.getElementById('doneBanner').classList.remove('visible');

    const fd = new FormData();
    files.forEach(f => fd.append('images', f, f.name));

    try {
      const res = await fetch('/convert', { method: 'POST', body: fd });
      if (!res.ok) throw new Error(await res.text());
      const blob = await res.blob();
      const url = URL.createObjectURL(blob);
      document.getElementById('downloadBtn').href = url;
      document.getElementById('doneBanner').classList.add('visible');
    } catch(err) {
      document.getElementById('statusMsg').textContent = '❌ Error: ' + err.message;
    } finally {
      document.getElementById('convertBtn').disabled = false;
    }
  }

  // ── Progress ──
  function updateProgress(msg) {
    const pct = Math.round(msg.percent * 100);
    document.getElementById('progFill').style.width = pct + '%';
    document.getElementById('progPct').textContent = pct + '%';
    document.getElementById('progLabel').textContent = msg.message;
    document.getElementById('statDone').textContent = msg.done + '/' + msg.total;
    document.getElementById('statSpeed').textContent = msg.speed.toFixed(1);
    document.getElementById('statETA').textContent = msg.eta > 0 ? msg.eta.toFixed(1) : '—';
    document.getElementById('statusMsg').textContent = msg.message;

    if (msg.percent >= 1) {
      document.getElementById('doneStats').textContent =
        msg.total + ' images @ ' + msg.speed.toFixed(1) + ' img/s';
    }
  }
