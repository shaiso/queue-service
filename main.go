package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Конфиг и типы

const (
	defaultWorkers   = 4
	defaultQueueSize = 64

	minWorksMs = 100
	maxWorksMs = 500

	backoffBase   = 200 * time.Millisecond
	backoffMax    = 5 * time.Second
	failPersent   = 20 // 20% задач должны падать
	listenAddress = ":8080"
)

type JobStatus string

const (
	StatusQueued  JobStatus = "queued"
	StatusRunning JobStatus = "running"
	StatusFailed  JobStatus = "failed"
	StatusDone    JobStatus = "done"
)

type Job struct {
	ID         string    `json:"id"`
	Payload    string    `json:"payload"`
	MaxRetries int       `json:"max_retries"`
	Attempts   int       `json:"attempts"`
	Status     JobStatus `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
	LastError  string    `json:"last_error,omitempty"`
}

// Хранилище задач

type JobStore struct {
	mu   sync.RWMutex
	jobs map[string]*Job
}

func NewJobStore() *JobStore {
	return &JobStore{jobs: make(map[string]*Job)}
}

func (s *JobStore) Add(job *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[job.ID]; exists {
		return fmt.Errorf("job with id %q already exists", job.ID)
	}
	now := time.Now()
	job.CreatedAt = now
	job.UpdatedAt = now
	s.jobs[job.ID] = job
	return nil
}

func (s *JobStore) Remove(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.jobs, id)
}

func (s *JobStore) Update(job *Job, status JobStatus, attempts int, LastErr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job.Status = status
	job.Attempts = attempts
	job.LastError = LastErr
	job.UpdatedAt = time.Now()
}

func (s *JobStore) Get(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	// вернет копию, чтобы избежать гонок при JSON-енкодинге
	cp := *job
	return cp, true
}

// Очередь и воркеры

type Server struct {
	store     *JobStore
	queue     chan *Job
	accepting atomic.Int32
	wg        sync.WaitGroup
	mux       *http.ServeMux
	httpSrv   *http.Server
}

func NewServer(workers, queueSize int) *Server {
	s := &Server{
		store: NewJobStore(),
		queue: make(chan *Job, queueSize),
		mux:   http.NewServeMux(),
	}
	s.accepting.Store(1)

	s.mux.HandleFunc("/enqueue", s.handleEnqueue)
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	// Необязательный эндпоинт для удобной проверки:
	s.mux.HandleFunc("/job", s.handleGetJob)

	s.httpSrv = &http.Server{
		Addr:    listenAddress,
		Handler: s.mux,
	}

	s.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer s.wg.Done()
			for job := range s.queue {
				s.processJob(workerID, job)
			}
		}(i + 1)
	}

	return s
}

func (s *Server) processJob(workerID int, job *Job) {
	attempt := 0
	for {
		//running
		s.store.Update(job, StatusRunning, attempt+1, "")
		//Симуляция работы 100-500мс
		workMs := minWorksMs + rand.Intn(maxWorksMs-minWorksMs+1)
		time.Sleep(time.Duration(workMs) * time.Millisecond)

		//Иметация ошибки 20%
		fail := rand.Intn(100) < failPersent
		if !fail {
			s.store.Update(job, StatusDone, attempt+1, "")
			log.Printf("[worker %d] job %s: DONE (attempt %d)", workerID, job.ID, attempt+1)
			return
		}

		// Ошибка
		if attempt >= job.MaxRetries {
			s.store.Update(job, StatusFailed, attempt+1, "simulated error")
			log.Printf("[worker %d] job %s: FAILED after %d attempts", workerID, job.ID, attempt+1)
			return
		}

		//Экспоненциальный бэкофф с джиттером
		backoff := calcBackoff(attempt)
		log.Printf("[worker %d] job %s: error, retry in %s (attempt %d/%d)",
			workerID, job.ID, backoff, attempt+1, job.MaxRetries+1)
		time.Sleep(backoff)
		attempt++
	}
}

func calcBackoff(attempt int) time.Duration {
	b := backoffBase << attempt
	if b > backoffMax {
		b = backoffMax
	}
	jitter := 0.5 + rand.Float64()
	return time.Duration(float64(b) * jitter)
}

// HTTPS handlers

type enqueueRequest struct {
	ID         string `json:"id"`
	Payload    string `json:"payload"`
	MaxRetries int    `json:"max_retries"`
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if s.accepting.Load() == 0 {
		http.Error(w, "shutting down: accepting new jobs is disabled", http.StatusServiceUnavailable)
		return
	}

	var req enqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	if req.ID == "" {
		http.Error(w, "field 'id' is required", http.StatusBadRequest)
		return
	}
	if req.MaxRetries < 0 {
		req.MaxRetries = 0
	}

	job := &Job{
		ID:         req.ID,
		Payload:    req.Payload,
		MaxRetries: req.MaxRetries,
		Status:     StatusQueued,
	}

	if err := s.store.Add(job); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	select {
	case s.queue <- job:
	default:
		s.store.Remove(job.ID)
		http.Error(w, "queue is full", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "enqueue",
		"id":     req.ID,
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	// Необязательный эндпоинт: GET /job?id=... (для проверки состояния (queued, running, done, failed))
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := r.URL.Query().Get("id")
	if id == "" {
		http.Error(w, "query param 'id' is required", http.StatusBadRequest)
		return
	}
	job, ok := s.store.Get(id)
	if !ok {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(job)
}

// Bootstrap / Shutdown

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func main() {
	rand.Seed(time.Now().UnixNano())

	workers := getenvInt("WORKERS", defaultWorkers)
	queueSize := getenvInt("QUEUE_SIZE", defaultQueueSize)

	s := NewServer(workers, queueSize)

	// Обработка сигналов для грейсфул-шатдауна
	shutdownDone := make(chan struct{})
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh

		log.Println("[shutdown] received signal, stopping to accept new jobs...")
		s.accepting.Store(0)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Останавливаем HTTP (ждёт завершения активных запросов).
		if err := s.httpSrv.Shutdown(ctx); err != nil {
			log.Printf("[shutdown] http shutdown error: %v", err)
		}

		// Закрываем очередь — воркеры выйдут, когда доработают текущие задачи.
		close(s.queue)

		// Ждём воркеров.
		s.wg.Wait()
		close(shutdownDone)
	}()

	log.Printf("Server started on %s | WORKERS=%d QUEUE_SIZE=%d", listenAddress, workers, queueSize)
	if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("ListenAndServe error: %v", err)
	}
	<-shutdownDone
	log.Println("Graceful shutdown complete.")
}
