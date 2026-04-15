// Copyright (c) 2026 Nawakarit
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License v3.0.
package main

import (
	"bytes"
	"embed"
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

//go:embed static/*
var staticFS embed.FS //เอาไฟล์ในโฟลเดอร์ static มาไว้ในตัวแปร staticFS

// ─────────────────────────────────────────────
//
//	Main
//
// ─────────────────────────────────────────────
func main() {

	// ใช้ embed (ตอน build)
	// fs := http.FS(staticFS)
	// http.Handle("/", http.FileServer(fs))

	// ใช้ไฟล์จริง (ตอน dev)
	http.Handle("/", http.FileServer(http.Dir("./static")))

	http.HandleFunc("/convert", convertHandler)
	http.HandleFunc("/ws", wsHandler)

	addr := ":8080"
	log.Printf("http://localhost%s\n", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

//─────────────────────────────────────────────
