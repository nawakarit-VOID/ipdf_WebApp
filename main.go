// Copyright (c) 2026 Nawakarit
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License v3.0.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jung-kurt/gofpdf"
	"github.com/nfnt/resize"
	_ "golang.org/x/image/bmp"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"
)

// ─────────────────────────────────────────────
//
//	Types
//
// ─────────────────────────────────────────────
type Job struct {
	index int
	name  string
	data  []byte
}

type Img struct {
	index int
	img   image.Image
}

type Encoded struct {
	index int
	buf   *bytes.Buffer
	w, h  float64
}

type ProgressMsg struct {
	Done    int     `json:"done"`
	Total   int     `json:"total"`
	Speed   float64 `json:"speed"`
	ETA     float64 `json:"eta"`
	Message string  `json:"message"`
	Percent float64 `json:"percent"`
}

// ─────────────────────────────────────────────
//
//	Globals
//
// ─────────────────────────────────────────────
var jpegPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

var imageExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true,
	".gif": true, ".webp": true, ".bmp": true,
	".tiff": true, ".tif": true,
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func isImage(name string) bool {
	lower := strings.ToLower(name)
	for ext := range imageExts {
		if strings.HasSuffix(lower, ext) {
			return true
		}
	}
	return false
}

func encodeJPEG(buf *bytes.Buffer, img image.Image) {
	jpeg.Encode(buf, img, &jpeg.Options{Quality: 90}) //nolint:errcheck
}

// ─────────────────────────────────────────────
//
//	Pipeline
//
// ─────────────────────────────────────────────
func runPipeline(files []Job, sendProgress func(ProgressMsg)) *bytes.Buffer {
	start := time.Now()
	total := len(files)
	cores := runtime.NumCPU()

	// Sort files by name for consistent order
	sort.Slice(files, func(i, j int) bool {
		return files[i].name < files[j].name
	})
	for i := range files {
		files[i].index = i
	}

	jobs := make(chan Job, cores*4)
	decoded := make(chan Img, cores*4)
	resized := make(chan Img, cores*4)
	encoded := make(chan Encoded, cores*4)

	decodeWorkers := cores * 2
	resizeWorkers := cores
	encodeWorkers := cores

	var wgDecode sync.WaitGroup
	var wgResize sync.WaitGroup
	var wgEncode sync.WaitGroup

	// Decode workers
	for i := 0; i < decodeWorkers; i++ {
		wgDecode.Add(1)
		go func() {
			defer wgDecode.Done()
			for j := range jobs {
				img, _, err := image.Decode(bytes.NewReader(j.data))
				if err != nil {
					continue
				}
				decoded <- Img{index: j.index, img: img}
			}
		}()
	}

	// Resize workers
	for i := 0; i < resizeWorkers; i++ {
		wgResize.Add(1)
		go func() {
			defer wgResize.Done()
			for im := range decoded {
				b := im.img.Bounds()
				if b.Dx() > 2480 {
					im.img = resize.Resize(2480, 0, im.img, resize.Bilinear)
				}
				resized <- im
			}
		}()
	}

	// Encode workers
	for i := 0; i < encodeWorkers; i++ {
		wgEncode.Add(1)
		go func() {
			defer wgEncode.Done()
			for im := range resized {
				buf := jpegPool.Get().(*bytes.Buffer)
				buf.Reset()
				encodeJPEG(buf, im.img)
				b := im.img.Bounds()
				encoded <- Encoded{
					index: im.index,
					buf:   buf,
					w:     float64(b.Dx()) * 0.264583,
					h:     float64(b.Dy()) * 0.264583,
				}
			}
		}()
	}

	// Feed jobs
	go func() {
		for _, f := range files {
			jobs <- f
		}
		close(jobs)
	}()

	go func() { wgDecode.Wait(); close(decoded) }()
	go func() { wgResize.Wait(); close(resized) }()
	go func() { wgEncode.Wait(); close(encoded) }()

	// Write PDF
	pdf := gofpdf.NewCustom(&gofpdf.InitType{
		UnitStr: "mm",
		Size:    gofpdf.SizeType{Wd: 210, Ht: 297},
	})
	pdf.SetAutoPageBreak(false, 0)
	pdf.SetMargins(0, 0, 0)

	buffer := map[int]Encoded{}
	next := 0
	done := 0

	for r := range encoded {
		buffer[r.index] = r
		for {
			res, ok := buffer[next]
			if !ok {
				break
			}
			delete(buffer, next)

			imgW := res.w
			imgH := res.h

			pdf.AddPageFormat("P", gofpdf.SizeType{Wd: imgW, Ht: imgH})
			name := fmt.Sprintf("img%d", next)
			opt := gofpdf.ImageOptions{ImageType: "JPG"}
			pdf.RegisterImageOptionsReader(name, opt, bytes.NewReader(res.buf.Bytes()))
			pdf.ImageOptions(name, 0, 0, imgW, imgH, false, opt, 0, "")

			jpegPool.Put(res.buf)

			next++
			done++

			elapsed := time.Since(start).Seconds()
			speed := float64(done) / elapsed
			per := elapsed / float64(done)
			eta := per * float64(total-done)

			sendProgress(ProgressMsg{
				Done:    done,
				Total:   total,
				Speed:   speed,
				ETA:     eta,
				Percent: float64(done) / float64(total),
				Message: fmt.Sprintf("Processing %d / %d images", done, total),
			})
		}
	}

	var out bytes.Buffer
	pdf.Output(&out)

	elapsed := time.Since(start).Seconds()
	sendProgress(ProgressMsg{
		Done:    total,
		Total:   total,
		Speed:   float64(total) / elapsed,
		ETA:     0,
		Percent: 1.0,
		Message: fmt.Sprintf("Done! %d images in %.1fs", total, elapsed),
	})

	return &out
}

// ─────────────────────────────────────────────
//
//	HTTP Handlers
//
// ─────────────────────────────────────────────

// wsClients holds active WebSocket connections
var (
	wsClients   = map[*websocket.Conn]bool{}
	wsClientsMu sync.Mutex
)

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer func() {
		wsClientsMu.Lock()
		delete(wsClients, conn)
		wsClientsMu.Unlock()
		conn.Close()
	}()
	wsClientsMu.Lock()
	wsClients[conn] = true
	wsClientsMu.Unlock()

	// Keep alive
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

func broadcast(msg ProgressMsg) {
	data, _ := json.Marshal(msg)
	wsClientsMu.Lock()
	defer wsClientsMu.Unlock()
	for conn := range wsClients {
		conn.WriteMessage(websocket.TextMessage, data)
	}
}

func convertHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// 500 MB max
	r.ParseMultipartForm(500 << 20)

	mr := r.MultipartForm
	if mr == nil {
		http.Error(w, "no multipart form", http.StatusBadRequest)
		return
	}

	var files []Job
	for _, headers := range mr.File {
		for _, fh := range headers {
			if !isImage(fh.Filename) {
				continue
			}
			f, err := fh.Open()
			if err != nil {
				continue
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				continue
			}
			files = append(files, Job{name: fh.Filename, data: data})
		}
	}

	if len(files) == 0 {
		http.Error(w, "no valid images found", http.StatusBadRequest)
		return
	}

	pdfBuf := runPipeline(files, broadcast)

	w.Header().Set("Content-Type", "application/pdf")
	w.Header().Set("Content-Disposition", `attachment; filename="output.pdf"`)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", pdfBuf.Len()))
	w.Write(pdfBuf.Bytes())
}

// readFileHeaders reads all file headers from a multipart form (unused — kept for reference)
func readFileHeaders(mr *multipart.Form) []*multipart.FileHeader {
	var all []*multipart.FileHeader
	for _, fhs := range mr.File {
		all = append(all, fhs...)
	}
	return all
}

// ─────────────────────────────────────────────
//
//	Embedded frontend
//
// ─────────────────────────────────────────────
func indexHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(htmlPage))

}

// ─────────────────────────────────────────────
//
//	Main
//
// ─────────────────────────────────────────────
func main() {
	http.HandleFunc("/", indexHandler)
	http.HandleFunc("/convert", convertHandler)
	http.HandleFunc("/ws", wsHandler)

	addr := ":8080"
	log.Printf("🖼️  Image → PDF Converter running at http://localhost%s\n", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// ─────────────────────────────────────────────
//
//	Embedded HTML (single-file, no assets needed)
//
// ─────────────────────────────────────────────
const htmlPage = `<!DOCTYPE html>
<html lang="th">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1.0"/>
<title>Image → PDF Converter</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Space+Mono:wght@400;700&family=Syne:wght@400;600;800&display=swap" rel="stylesheet">
<style>
  :root {
    --bg: #0a0a0f;
    --surface: #13131a;
    --surface2: #1c1c27;
    --border: #2a2a3d;
    --accent: #6c63ff;
    --accent2: #ff6584;
    --accent3: #43e97b;
    --text: #e8e8f0;
    --muted: #5a5a7a;
    --radius: 12px;
  }

  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: var(--bg);
    color: var(--text);
    font-family: 'Syne', sans-serif;
    min-height: 100vh;
    display: flex;
    flex-direction: column;
    align-items: center;
    padding: 40px 20px 80px;
    overflow-x: hidden;
  }

  /* Noise texture overlay */
  body::before {
    content: '';
    position: fixed;
    inset: 0;
    background-image: url("data:image/svg+xml,%3Csvg viewBox='0 0 200 200' xmlns='http://www.w3.org/2000/svg'%3E%3Cfilter id='n'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='0.9' numOctaves='4' stitchTiles='stitch'/%3E%3C/filter%3E%3Crect width='100%25' height='100%25' filter='url(%23n)' opacity='0.04'/%3E%3C/svg%3E");
    pointer-events: none;
    z-index: 0;
  }

  .wrap { position: relative; z-index: 1; width: 100%; max-width: 780px; }

  /* Header */
  header {
    text-align: center;
    margin-bottom: 48px;
  }
  .logo-line {
    display: flex; align-items: center; justify-content: center; gap: 14px;
    margin-bottom: 10px;
  }
  .logo-icon {
    width: 48px; height: 48px;
    background: linear-gradient(135deg, var(--accent), var(--accent2));
    border-radius: 14px;
    display: flex; align-items: center; justify-content: center;
    font-size: 24px;
    box-shadow: 0 0 32px rgba(108,99,255,0.4);
  }
  h1 {
    font-family: 'Syne', sans-serif;
    font-size: clamp(24px, 5vw, 36px);
    font-weight: 800;
    letter-spacing: -1px;
    background: linear-gradient(135deg, #fff 30%, var(--accent));
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
    background-clip: text;
  }
  .subtitle {
    color: var(--muted);
    font-size: 14px;
    font-family: 'Space Mono', monospace;
    letter-spacing: 0.5px;
  }

  /* Drop zone */
  #dropzone {
    border: 2px dashed var(--border);
    border-radius: var(--radius);
    background: var(--surface);
    padding: 56px 32px;
    text-align: center;
    cursor: pointer;
    transition: border-color 0.2s, background 0.2s, transform 0.15s;
    position: relative;
    overflow: hidden;
  }
  #dropzone::after {
    content: '';
    position: absolute;
    inset: 0;
    background: radial-gradient(circle at 50% 50%, rgba(108,99,255,0.07) 0%, transparent 70%);
    pointer-events: none;
  }
  #dropzone.drag-over, #dropzone:hover {
    border-color: var(--accent);
    background: #15152080;
    transform: scale(1.005);
  }
  #dropzone.drag-over {
    border-color: var(--accent3);
    background: rgba(67,233,123,0.05);
  }
  .drop-icon { font-size: 52px; margin-bottom: 16px; display: block; }
  .drop-title {
    font-size: 20px;
    font-weight: 600;
    margin-bottom: 8px;
  }
  .drop-sub {
    color: var(--muted);
    font-size: 13px;
    font-family: 'Space Mono', monospace;
  }
  #fileInput { display: none; }

  /* File tags */
  #fileTags {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin-top: 20px;
    min-height: 0;
  }
  .file-tag {
    background: var(--surface2);
    border: 1px solid var(--border);
    border-radius: 999px;
    padding: 5px 12px 5px 10px;
    font-size: 12px;
    font-family: 'Space Mono', monospace;
    display: flex;
    align-items: center;
    gap: 6px;
    animation: tagIn 0.2s ease;
  }
  @keyframes tagIn {
    from { opacity:0; transform: scale(0.85) translateY(4px); }
    to   { opacity:1; transform: scale(1) translateY(0); }
  }
  .file-tag .rm {
    cursor: pointer;
    color: var(--muted);
    font-size: 14px;
    line-height: 1;
    transition: color 0.15s;
  }
  .file-tag .rm:hover { color: var(--accent2); }
  .file-tag .thumb {
    width: 22px; height: 22px;
    border-radius: 4px;
    object-fit: cover;
    flex-shrink: 0;
  }

  /* Stats bar */
  #statsBar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-top: 16px;
    font-size: 12px;
    font-family: 'Space Mono', monospace;
    color: var(--muted);
    opacity: 0;
    transition: opacity 0.3s;
  }
  #statsBar.visible { opacity: 1; }

  /* Convert button */
  #convertBtn {
    width: 100%;
    margin-top: 24px;
    padding: 18px;
    font-family: 'Syne', sans-serif;
    font-size: 16px;
    font-weight: 700;
    letter-spacing: 0.5px;
    background: linear-gradient(135deg, var(--accent), #8b5cf6);
    color: white;
    border: none;
    border-radius: var(--radius);
    cursor: pointer;
    transition: opacity 0.2s, transform 0.15s, box-shadow 0.2s;
    box-shadow: 0 4px 24px rgba(108,99,255,0.3);
  }
  #convertBtn:hover:not(:disabled) {
    transform: translateY(-2px);
    box-shadow: 0 8px 32px rgba(108,99,255,0.45);
  }
  #convertBtn:active:not(:disabled) { transform: translateY(0); }
  #convertBtn:disabled {
    opacity: 0.4;
    cursor: not-allowed;
    transform: none;
  }

  /* Progress section */
  #progressSection {
    margin-top: 28px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 24px;
    display: none;
  }
  #progressSection.visible { display: block; animation: fadeUp 0.3s ease; }
  @keyframes fadeUp {
    from { opacity:0; transform: translateY(8px); }
    to   { opacity:1; transform: translateY(0); }
  }

  .prog-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 12px;
  }
  .prog-label {
    font-size: 13px;
    font-family: 'Space Mono', monospace;
    color: var(--muted);
  }
  .prog-pct {
    font-size: 22px;
    font-weight: 800;
    color: var(--accent);
    font-family: 'Space Mono', monospace;
  }

  .prog-track {
    width: 100%;
    height: 6px;
    background: var(--surface2);
    border-radius: 999px;
    overflow: hidden;
    margin-bottom: 16px;
  }
  .prog-fill {
    height: 100%;
    background: linear-gradient(90deg, var(--accent), var(--accent3));
    border-radius: 999px;
    width: 0%;
    transition: width 0.3s ease;
    position: relative;
  }
  .prog-fill::after {
    content: '';
    position: absolute;
    right: 0; top: 0; bottom: 0;
    width: 40px;
    background: linear-gradient(90deg, transparent, rgba(255,255,255,0.3));
    border-radius: 999px;
  }

  .prog-stats {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 12px;
    margin-bottom: 16px;
  }
  .prog-stat {
    background: var(--surface2);
    border-radius: 8px;
    padding: 12px;
    text-align: center;
  }
  .prog-stat-val {
    font-family: 'Space Mono', monospace;
    font-size: 18px;
    font-weight: 700;
    color: var(--text);
  }
  .prog-stat-lbl {
    font-size: 10px;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: 1px;
    margin-top: 2px;
    font-family: 'Space Mono', monospace;
  }

  #statusMsg {
    font-size: 13px;
    font-family: 'Space Mono', monospace;
    color: var(--muted);
    text-align: center;
    min-height: 20px;
  }

  /* Done banner */
  #doneBanner {
    display: none;
    margin-top: 20px;
    padding: 20px;
    background: linear-gradient(135deg, rgba(67,233,123,0.1), rgba(67,233,123,0.05));
    border: 1px solid rgba(67,233,123,0.3);
    border-radius: var(--radius);
    text-align: center;
    animation: fadeUp 0.4s ease;
  }
  #doneBanner.visible { display: block; }
  .done-icon { font-size: 36px; margin-bottom: 8px; }
  .done-title { font-size: 18px; font-weight: 700; color: var(--accent3); margin-bottom: 4px; }
  .done-sub { font-size: 12px; font-family: 'Space Mono', monospace; color: var(--muted); }
  #downloadBtn {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    margin-top: 14px;
    padding: 12px 28px;
    background: var(--accent3);
    color: #0a0a0f;
    border-radius: 8px;
    font-weight: 700;
    font-size: 14px;
    text-decoration: none;
    transition: opacity 0.2s, transform 0.15s;
  }
  #downloadBtn:hover { opacity: 0.9; transform: translateY(-1px); }

  /* Formats */
  .formats {
    margin-top: 40px;
    padding: 20px 24px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    display: flex;
    align-items: center;
    gap: 16px;
    flex-wrap: wrap;
  }
  .formats-lbl {
    font-size: 11px;
    font-family: 'Space Mono', monospace;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: 1.5px;
    flex-shrink: 0;
  }
  .fmt-badge {
    background: var(--surface2);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 3px 10px;
    font-size: 11px;
    font-family: 'Space Mono', monospace;
    color: var(--muted);
  }
</style>
</head>
<body>
<div class="wrap">

  <header>
    <div class="logo-line">
      <div class="logo-icon">🖼️</div>
      <h1>Image → PDF</h1>
    </div>
    <p class="subtitle">concurrent pipeline • zero-border • server-side processing</p>
  </header>

  <!-- Drop zone -->
  <div id="dropzone" onclick="document.getElementById('fileInput').click()">
    <span class="drop-icon">📂</span>
      <div class="drop-title">Drop folder here</div>
      <div class="drop-sub">or click to browse · select an entire folder</div>
    <input type="file" id="fileInput" multiple webkitdirectory/>
  </div>

  <!-- File tags -->
  <div id="fileTags"></div>
  <div id="statsBar">
    <span id="fileCount">0 files</span>
    <span id="totalSize">0 KB</span>
    <span id="clearAll" style="cursor:pointer;color:var(--accent2);" onclick="clearFiles()">clear all ×</span>
  </div>

  <!-- Convert button -->
  <button id="convertBtn" disabled onclick="startConvert()">▶  Convert to PDF</button>

  <!-- Progress -->
  <div id="progressSection">
    <div class="prog-header">
      <span class="prog-label" id="progLabel">Processing...</span>
      <span class="prog-pct" id="progPct">0%</span>
    </div>
    <div class="prog-track"><div class="prog-fill" id="progFill"></div></div>
    <div class="prog-stats">
      <div class="prog-stat">
        <div class="prog-stat-val" id="statDone">0</div>
        <div class="prog-stat-lbl">Done</div>
      </div>
      <div class="prog-stat">
        <div class="prog-stat-val" id="statSpeed">—</div>
        <div class="prog-stat-lbl">img/s</div>
      </div>
      <div class="prog-stat">
        <div class="prog-stat-val" id="statETA">—</div>
        <div class="prog-stat-lbl">ETA (s)</div>
      </div>
    </div>
    <div id="statusMsg">Waiting...</div>
  </div>

  <!-- Done banner -->
  <div id="doneBanner">
    <div class="done-icon">✅</div>
    <div class="done-title">Conversion Complete!</div>
    <div class="done-sub" id="doneStats"></div>
    <a id="downloadBtn" href="#" download="output.pdf">⬇  Download PDF</a>
  </div>

  <!-- Formats -->
  <div class="formats">
    <span class="formats-lbl">Supported</span>
    <span class="fmt-badge">JPG</span>
    <span class="fmt-badge">PNG</span>
    <span class="fmt-badge">GIF</span>
    <span class="fmt-badge">WEBP</span>
    <span class="fmt-badge">BMP</span>
    <span class="fmt-badge">TIFF</span>
  </div>

</div>

<script>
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
</script>
</body>
</html>
`
