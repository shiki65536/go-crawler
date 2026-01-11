# 🔀 Go Concurrent Web Crawler

A lightweight concurrent web crawler built to practice Go’s goroutines, channels, and real-world service patterns (timeouts, cancellation, SSE).

## Tech Stack

- **Worker Pool Pattern** - bounded concurrency with goroutines
- **Channels** - CSP-style communication between workers
- **Thread-safe Operations** - proper mutex usage for shared state
- **Context Cancellation** - graceful shutdown and timeout handling
- **SSE (Server-Sent Events)** - real-time progress updates
- **Zero external dependencies** - pure Go lib only.
- **Scope:** This crawler fetches only the provided URLs (no recursive link discovery).

## Features

- **Real-time worker status** - see what each goroutine is doing
- **Progress tracking** - live statistics and completion rate
- **Rate limiting** - configurable delay between requests
- **SSE updates** - instant UI refresh without polling

## Quick Start

```bash
# Start server
go run cmd/server/main.go

# Open browser
open http://localhost:8080
```

## Architecture

```
┌─────────────┐
│   Browser   │ (Dashboard UI)
└──────┬──────┘
       │ HTTP / SSE
┌──────▼──────────────┐
│    API Layer        │ handlers.go
└──────┬──────────────┘
       │
┌──────▼──────────────┐
│  Crawler Engine     │ crawler.go
│                     │
│  ┌──────────────┐   │
│  │ Job Queue    │   │
│  └──────┬───────┘   │
│         │           │
│  ┌──────▼───────┐   │
│  │ Worker Pool  │   │──────► External URLs
│  │ (5 workers)  │   │        (HTTP GET + Retry)
│  └──────┬───────┘   │
│         │           │
│  ┌──────▼───────┐   │
│  │  Results     │   │
│  └──────────────┘   │
└──────┬──────────────┘
       │
┌──────▼──────────────┐
│  Storage Layer      │ memory.go
│  (Thread-safe)      │
└─────────────────────┘
```

## Project Structure

```
go-crawler/
├── cmd/
│   └── server/
│       └── main.go              # Server initialization, routing
├── internal/
│   ├── api/
│   │   ├── handlers.go          # HTTP handlers, SSE streaming
│   │   └── web/
│   │       └── index.html       # Dashboard UI
│   ├── crawler/
│   │   └── crawler.go           # Worker pool, concurrent fetching
│   └── storage/
│       └── memory.go            # Thread-safe in-memory store
├── go.mod
└── README.md
```

## API Endpoints

| Endpoint              | Method | Description                      |
| --------------------- | ------ | -------------------------------- |
| `/`                   | GET    | Dashboard UI                     |
| `/api/crawl/start`    | POST   | Start crawling `{"urls": [...]}` |
| `/api/crawl/status`   | GET    | Get current status and progress  |
| `/api/crawl/progress` | GET    | SSE stream of real-time updates  |
| `/api/articles`       | GET    | Get all crawled articles         |
| `/api/stats`          | GET    | Get statistics                   |

### Example Usage

```bash
# Start crawling
curl -X POST http://localhost:8080/api/crawl/start \
  -H "Content-Type: application/json" \
  -d '{"urls": ["https://example.com", "https://golang.org"]}'

# Get status
curl http://localhost:8080/api/crawl/status

# Stream progress (SSE)
curl -N http://localhost:8080/api/crawl/progress
```
