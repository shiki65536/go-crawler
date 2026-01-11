package storage

import (
	"sync"
	"time"
)

type Article struct {
	URL       string    `json:"url"`
	Title     string    `json:"title"`
	CrawledAt time.Time `json:"crawled_at"`
}

type Store interface {
	Save(article Article)
	GetAll() []Article
	Count() int
	Clear()
}

type MemoryStore struct {
	mu       sync.RWMutex
	articles []Article
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		articles: make([]Article, 0),
	}
}

func (s *MemoryStore) Save(article Article) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.articles = append(s.articles, article)
}

func (s *MemoryStore) GetAll() []Article {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	result := make([]Article, len(s.articles))
	copy(result, s.articles)
	return result
}

func (s *MemoryStore) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.articles)
}

func (s *MemoryStore) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.articles = make([]Article, 0)
}