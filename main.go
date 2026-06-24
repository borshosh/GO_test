package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type waiter chan string

type queue struct {
	messages []string
	waiters  []waiter
}

var (
	queues = map[string]*queue{}
	mu     sync.Mutex
)

func getQueue(name string) *queue {
	q, ok := queues[name]
	if !ok {
		q = &queue{}
		queues[name] = q
	}
	return q
}

func handle(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		q := getQueue(name)
		if len(q.waiters) > 0 {
			w := q.waiters[0]
			q.waiters = q.waiters[1:]
			mu.Unlock()
			w <- v
		} else {
			q.messages = append(q.messages, v)
			mu.Unlock()
		}

	case http.MethodGet:
		mu.Lock()
		q := getQueue(name)
		if len(q.messages) > 0 {
			msg := q.messages[0]
			q.messages = q.messages[1:]
			mu.Unlock()
			if _, err := w.Write([]byte(msg)); err != nil {
				log.Printf("write error: %v", err)
			}
			return
		}

		timeoutStr := r.URL.Query().Get("timeout")
		if timeoutStr == "" {
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		d, err := time.ParseDuration(timeoutStr + "s")
		if err != nil {
			mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		ch := make(waiter, 1)
		q.waiters = append(q.waiters, ch)
		mu.Unlock()

		select {
		case msg := <-ch:
			if _, err := w.Write([]byte(msg)); err != nil {
				log.Printf("write error: %v", err)
			}
		case <-time.After(d):
			mu.Lock()
			ww := getQueue(name).waiters
			for i, c := range ww {
				if c == ch {
					getQueue(name).waiters = append(ww[:i], ww[i+1:]...)
					break
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := "8080"
	if len(os.Args) > 1 {
		port = os.Args[1]
	}

	srv := &http.Server{Addr: ":" + port, Handler: http.HandlerFunc(handle)}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen error: %v", err)
		}
	}()

	log.Printf("listening on :%s", port)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down...")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown error: %v", err)
	}
}
