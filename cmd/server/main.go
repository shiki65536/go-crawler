package main

import (
	"log"
	"net/http"
	"time"

	"go-crawler/internal/api"
	"go-crawler/internal/crawler"
	"go-crawler/internal/storage"
)

func main() {
	store := storage.NewMemoryStore()

	c := crawler.NewCrawler(crawler.Config{
		Workers:   5,
		RateLimit: 100 * time.Millisecond,
		Timeout:   10 * time.Second,
	}, store)

	handler := api.NewHandler(c, store)

	mux := http.NewServeMux()
	mux.HandleFunc("/", handler.ServeHome)
	mux.HandleFunc("/api/crawl/start", handler.StartCrawl)
	mux.HandleFunc("/api/crawl/status", handler.GetStatus)
	mux.HandleFunc("/api/crawl/progress", handler.StreamProgress)
	mux.HandleFunc("/api/articles", handler.GetArticles)
	mux.HandleFunc("/api/stats", handler.GetStats)

	log.Println("Server starting on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}