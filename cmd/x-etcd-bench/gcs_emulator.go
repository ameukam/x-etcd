package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// gcsObject stores an in-memory object for the deterministic local GCS JSON API emulator.
type gcsObject struct {
	name       string
	data       []byte
	generation int64
}

// gcsEmulator implements the Google Cloud Storage JSON API subset used by
// cloud.google.com/go/storage and raw HTTP clients, with zero external network.
type gcsEmulator struct {
	mu      sync.RWMutex
	buckets map[string]map[string]*gcsObject
	genSeq  int64
	srv     *httptest.Server
}

func startGCSEmulator() *gcsEmulator {
	e := &gcsEmulator{
		buckets: make(map[string]map[string]*gcsObject),
	}
	e.srv = httptest.NewServer(http.HandlerFunc(e.serveHTTP))
	return e
}

func (e *gcsEmulator) URL() string { return e.srv.URL }
func (e *gcsEmulator) Close()      { e.srv.Close() }

func (e *gcsEmulator) ensureBucket(bucket string) map[string]*gcsObject {
	b, ok := e.buckets[bucket]
	if !ok {
		b = make(map[string]*gcsObject)
		e.buckets[bucket] = b
	}
	return b
}

func (e *gcsEmulator) serveHTTP(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path

	// Upload: POST /upload/storage/v1/b/{bucket}/o
	if strings.HasPrefix(p, "/upload/storage/v1/b/") {
		rest := strings.TrimPrefix(p, "/upload/storage/v1/b/")
		bucket, tail, ok := strings.Cut(rest, "/")
		if !ok || tail != "o" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		e.handleUpload(w, r, bucket)
		return
	}

	// Download: GET /download/storage/v1/b/{bucket}/o/{object} or /{bucket}/{object}
	if strings.HasPrefix(p, "/download/storage/v1/b/") {
		rest := strings.TrimPrefix(p, "/download/storage/v1/b/")
		bucket, tail, ok := strings.Cut(rest, "/o/")
		if !ok {
			http.NotFound(w, r)
			return
		}
		objName, _ := url.PathUnescape(tail)
		e.handleDownload(w, bucket, objName)
		return
	}

	// Standard JSON API: /storage/v1/b/{bucket}/o[/{object}]
	if strings.HasPrefix(p, "/storage/v1/b/") {
		rest := strings.TrimPrefix(p, "/storage/v1/b/")
		bucket, tail, ok := strings.Cut(rest, "/")
		if !ok {
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"kind": "storage#bucket", "name": bucket})
				return
			}
			http.NotFound(w, r)
			return
		}
		if tail == "o" {
			switch r.Method {
			case http.MethodGet:
				e.handleList(w, r, bucket)
			case http.MethodPost:
				e.handleUpload(w, r, bucket)
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
			return
		}
		if strings.HasPrefix(tail, "o/") {
			rawName := strings.TrimPrefix(tail, "o/")
			objName, _ := url.PathUnescape(rawName)
			switch r.Method {
			case http.MethodGet:
				if r.URL.Query().Get("alt") == "media" {
					e.handleDownload(w, bucket, objName)
				} else {
					e.handleGetMeta(w, bucket, objName)
				}
			case http.MethodDelete:
				e.handleDelete(w, bucket, objName)
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
			return
		}
	}

	// Direct XML-style download fallback used by some GCS readers: GET /{bucket}/{object}
	trimmed := strings.TrimPrefix(p, "/")
	if bucket, obj, ok := strings.Cut(trimmed, "/"); ok && bucket != "" && obj != "" {
		switch r.Method {
		case http.MethodGet:
			e.handleDownload(w, bucket, obj)
			return
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			e.putObject(w, r, bucket, obj, body)
			return
		case http.MethodDelete:
			e.handleDelete(w, bucket, obj)
			return
		}
	}

	http.NotFound(w, r)
}

func (e *gcsEmulator) handleUpload(w http.ResponseWriter, r *http.Request, bucket string) {
	name := r.URL.Query().Get("name")
	var data []byte

	ct := r.Header.Get("Content-Type")
	mediaType, params, err := mime.ParseMediaType(ct)
	if err == nil && strings.HasPrefix(mediaType, "multipart/") {
		mr := multipart.NewReader(r.Body, params["boundary"])
		for i := 0; ; i++ {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			b, err := io.ReadAll(part)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if i == 0 && strings.Contains(part.Header.Get("Content-Type"), "application/json") {
				var meta struct {
					Name string `json:"name"`
				}
				if json.Unmarshal(b, &meta) == nil && meta.Name != "" {
					name = meta.Name
				}
			} else {
				data = b
			}
		}
	} else {
		var err error
		data, err = io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}

	if name == "" {
		http.Error(w, "missing object name", http.StatusBadRequest)
		return
	}
	e.putObject(w, r, bucket, name, data)
}

func (e *gcsEmulator) putObject(w http.ResponseWriter, r *http.Request, bucket, name string, data []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	b := e.ensureBucket(bucket)

	if cond := r.URL.Query().Get("ifGenerationMatch"); cond != "" {
		want, err := strconv.ParseInt(cond, 10, 64)
		if err == nil {
			var cur int64
			if existing, ok := b[name]; ok {
				cur = existing.generation
			}
			if cur != want {
				http.Error(w, "precondition failed", http.StatusPreconditionFailed)
				return
			}
		}
	}

	e.genSeq++
	cp := make([]byte, len(data))
	copy(cp, data)
	obj := &gcsObject{name: name, data: cp, generation: e.genSeq}
	b[name] = obj

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(objectJSON(bucket, obj))
}

func (e *gcsEmulator) handleDownload(w http.ResponseWriter, bucket, name string) {
	e.mu.RLock()
	b := e.buckets[bucket]
	var obj *gcsObject
	if b != nil {
		obj = b[name]
	}
	var data []byte
	var gen int64
	if obj != nil {
		data = obj.data
		gen = obj.generation
	}
	e.mu.RUnlock()

	if obj == nil {
		http.NotFound(w, nil)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Goog-Generation", strconv.FormatInt(gen, 10))
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = io.Copy(w, bytes.NewReader(data))
}

func (e *gcsEmulator) handleGetMeta(w http.ResponseWriter, bucket, name string) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	b := e.buckets[bucket]
	if b == nil || b[name] == nil {
		http.NotFound(w, nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(objectJSON(bucket, b[name]))
}

func (e *gcsEmulator) handleDelete(w http.ResponseWriter, bucket, name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	b := e.buckets[bucket]
	if b == nil || b[name] == nil {
		http.NotFound(w, nil)
		return
	}
	delete(b, name)
	w.WriteHeader(http.StatusNoContent)
}

func (e *gcsEmulator) handleList(w http.ResponseWriter, r *http.Request, bucket string) {
	prefix := r.URL.Query().Get("prefix")
	startOffset := r.URL.Query().Get("startOffset")
	endOffset := r.URL.Query().Get("endOffset")

	e.mu.RLock()
	b := e.buckets[bucket]
	var names []string
	for k := range b {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		if startOffset != "" && k < startOffset {
			continue
		}
		if endOffset != "" && k >= endOffset {
			continue
		}
		names = append(names, k)
	}
	sort.Strings(names)
	items := make([]map[string]any, 0, len(names))
	for _, k := range names {
		items = append(items, objectJSON(bucket, b[k]))
	}
	e.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"kind":  "storage#objects",
		"items": items,
	})
}

func objectJSON(bucket string, obj *gcsObject) map[string]any {
	return map[string]any{
		"kind":       "storage#object",
		"id":         fmt.Sprintf("%s/%s/%d", bucket, obj.name, obj.generation),
		"bucket":     bucket,
		"name":       obj.name,
		"generation": strconv.FormatInt(obj.generation, 10),
		"size":       strconv.Itoa(len(obj.data)),
	}
}
