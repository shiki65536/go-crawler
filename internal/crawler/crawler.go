package crawler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go-crawler/internal/storage"
)

type Config struct {
	Workers   int
	RateLimit time.Duration
	Timeout   time.Duration
}

type Crawler struct {
	config Config
	store  storage.Store
	client *http.Client
	
	mu         sync.RWMutex
	status     Status
	progress   Progress
	
	stopCh     chan struct{}
	progressCh chan Progress
}

type Status string

const (
	StatusIdle    Status = "idle"
	StatusRunning Status = "running"
	StatusStopped Status = "stopped"
)

type Progress struct {
	Total        int            `json:"total"`
	Completed    int            `json:"completed"`
	Failed       int            `json:"failed"`
	Rate         float64        `json:"rate"`
	StartTime    time.Time      `json:"start_time"`
	WorkerStatus []WorkerStatus `json:"workers"`
}

type WorkerStatus struct {
	ID      int    `json:"id"`
	Status  string `json:"status"`
	Current string `json:"current"`
}

func NewCrawler(config Config, store storage.Store) *Crawler {
	return &Crawler{
		config: config,
		store:  store,
		client: &http.Client{
			Timeout: config.Timeout,
		},
		status:     StatusIdle,
		stopCh:     make(chan struct{}),
		progressCh: make(chan Progress, 100),
	}
}

func (c *Crawler) Start(ctx context.Context, urls []string) error {
	c.mu.Lock()
	if c.status == StatusRunning {
		c.mu.Unlock()
		return fmt.Errorf("crawler already running")
	}
	c.status = StatusRunning
	c.progress = Progress{
		Total:        len(urls),
		StartTime:    time.Now(),
		WorkerStatus: make([]WorkerStatus, c.config.Workers),
	}
	c.stopCh = make(chan struct{})
	c.mu.Unlock()

	go c.crawl(ctx, urls)
	return nil
}

func (c *Crawler) crawl(ctx context.Context, urls []string) {
	defer func() {
		c.mu.Lock()
		c.status = StatusIdle
		c.mu.Unlock()
	}()

	jobs := make(chan string, len(urls))
	results := make(chan Result, len(urls))

	var wg sync.WaitGroup
	for i := 0; i < c.config.Workers; i++ {
		wg.Add(1)
		go c.worker(ctx, i, jobs, results, &wg)
	}

	go func() {
		for _, url := range urls {
			select {
			case jobs <- url:
			case <-c.stopCh:
				close(jobs)
				return
			case <-ctx.Done():
				close(jobs)
				return
			}
		}
		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	for result := range results {
		c.mu.Lock()
		if result.Error != nil {
			c.progress.Failed++
		} else {
			c.progress.Completed++
			c.store.Save(result.Article)
		}
		
		elapsed := time.Since(c.progress.StartTime).Seconds()
		if elapsed > 0 {
			c.progress.Rate = float64(c.progress.Completed) / elapsed
		}
		
		select {
		case c.progressCh <- c.progress:
		default:
		}
		c.mu.Unlock()
	}
}

func (c *Crawler) worker(ctx context.Context, id int, jobs <-chan string, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(c.config.RateLimit)
	defer ticker.Stop()

	for {
		select {
		case url, ok := <-jobs:
			if !ok {
				c.updateWorkerStatus(id, "idle", "")
				return
			}

			c.updateWorkerStatus(id, "working", url)
			
			<-ticker.C
			
			result := c.fetchWithRetry(ctx, url)
			results <- result
			
		case <-c.stopCh:
			c.updateWorkerStatus(id, "stopped", "")
			return
		case <-ctx.Done():
			c.updateWorkerStatus(id, "stopped", "")
			return
		}
	}
}

func (c *Crawler) fetchWithRetry(ctx context.Context, url string) Result {
	var lastErr error
	
	for attempt := 0; attempt < 2; attempt++ {
		article, err := c.fetch(ctx, url)
		if err == nil {
			return Result{Article: article}
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	
	return Result{Error: fmt.Errorf("failed after 2 retries: %w", lastErr)}
}

func (c *Crawler) fetch(ctx context.Context, url string) (storage.Article, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return storage.Article{}, err
	}
	
	req.Header.Set("User-Agent", "GoCrawler/1.0")

	resp, err := c.client.Do(req)
	if err != nil {
		return storage.Article{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return storage.Article{}, fmt.Errorf("status code: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return storage.Article{}, err
	}

	title := extractTitle(string(body))
	
	return storage.Article{
		URL:       url,
		Title:     title,
		CrawledAt: time.Now(),
	}, nil
}

func (c *Crawler) updateWorkerStatus(id int, status, current string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if id < len(c.progress.WorkerStatus) {
		c.progress.WorkerStatus[id] = WorkerStatus{
			ID:      id,
			Status:  status,
			Current: current,
		}
	}
}

func (c *Crawler) GetStatus() Status {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status
}

func (c *Crawler) GetProgress() Progress {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.progress
}

func (c *Crawler) GetProgressChan() <-chan Progress {
	return c.progressCh
}

func (c *Crawler) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if c.status == StatusRunning {
		close(c.stopCh)
		c.status = StatusStopped
	}
}

type Result struct {
	Article storage.Article
	Error   error
}

func extractTitle(html string) string {
	start := strings.Index(html, "<title>")
	if start == -1 {
		return "Untitled"
	}
	start += 7
	end := strings.Index(html[start:], "</title>")
	if end == -1 {
		return "Untitled"
	}
	return html[start : start+end]
}