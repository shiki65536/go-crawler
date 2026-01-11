package api

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go-crawler/internal/crawler"
	"go-crawler/internal/storage"
)

//go:embed web/index.html
var indexHTML embed.FS

type Handler struct {
	crawler *crawler.Crawler
	store   storage.Store
}

func NewHandler(c *crawler.Crawler, store storage.Store) *Handler {
	return &Handler{
		crawler: c,
		store:   store,
	}
}

type StartRequest struct {
	URLs []string `json:"urls"`
}

type Response struct {
	Success bool        `json:"success"`
	Message string      `json:"message,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}

func (h *Handler) ServeHome(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	
	data, err := indexHTML.ReadFile("web/index.html")
	if err != nil {
		http.Error(w, "Could not load page", http.StatusInternalServerError)
		return
	}
	
	w.Header().Set("Content-Type", "text/html")
	w.Write(data)
}

// This API starts an asynchronous crawl job.
// Progress is streamed to clients via Server-Sent Events (SSE).
func (h *Handler) StartCrawl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req StartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if len(req.URLs) == 0 {
		writeError(w, http.StatusBadRequest, "urls cannot be empty")
		return
	}

	ctx := context.Background()
	if err := h.crawler.Start(ctx, req.URLs); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}

	writeJSON(w, Response{
		Success: true,
		Message: fmt.Sprintf("started crawling %d URLs", len(req.URLs)),
	})
}

func (h *Handler) GetStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	status := h.crawler.GetStatus()
	progress := h.crawler.GetProgress()

	writeJSON(w, Response{
		Success: true,
		Data: map[string]interface{}{
			"status":   status,
			"progress": progress,
		},
	})
}

func (h *Handler) StreamProgress(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	progressCh := h.crawler.GetProgressChan()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case progress, ok := <-progressCh:
			if !ok {
				return
			}
			data, _ := json.Marshal(progress)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()

		case <-ticker.C:
			progress := h.crawler.GetProgress()
			data, _ := json.Marshal(progress)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()

		case <-r.Context().Done():
			return
		}
	}
}

func (h *Handler) GetArticles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	articles := h.store.GetAll()

	writeJSON(w, Response{
		Success: true,
		Data: map[string]interface{}{
			"count":    len(articles),
			"articles": articles,
		},
	})
}

func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	writeJSON(w, Response{
		Success: true,
		Data: map[string]interface{}{
			"total_articles": h.store.Count(),
			"status":         h.crawler.GetStatus(),
		},
	})
}

func writeJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(Response{
		Success: false,
		Message: message,
	})
}