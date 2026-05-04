package main

import (
	"container/list"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type waiter struct {
	ch chan string
}
type MessageQueue struct {
	mux     sync.Mutex
	message []string
	waiters *list.List
}
type QueueBroker struct {
	mux    sync.Mutex
	queues map[string]*MessageQueue
}

func NewMessageQueue() *MessageQueue {
	return &MessageQueue{
		mux:     sync.Mutex{},
		message: []string{},
		waiters: list.New(),
	}
}

func NewQueueBroker() *QueueBroker {
	return &QueueBroker{
		queues: make(map[string]*MessageQueue),
	}
}

func (broker *QueueBroker) messPutHandler(w http.ResponseWriter, r *http.Request) {
	queueName := r.URL.Path[1:]
	message := r.URL.Query().Get("v")
	if message == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	broker.mux.Lock()
	queue, ok := broker.queues[queueName]
	if !ok {
		queue = NewMessageQueue()
		broker.queues[queueName] = queue
	}
	broker.mux.Unlock()

	queue.mux.Lock()
	if queue.waiters.Len() > 0 {
		elem := queue.waiters.Front()
		reg := elem.Value.(*waiter)
		queue.waiters.Remove(elem)
		queue.mux.Unlock()
		reg.ch <- message
	} else {
		queue.message = append(queue.message, message)
		queue.mux.Unlock()
	}

	w.WriteHeader(200)
	return
}

func (broker *QueueBroker) messGetHandler(w http.ResponseWriter, r *http.Request) {
	queueName := r.URL.Path[1:]
	timeoutStr := r.URL.Query().Get("timeout")
	var timeoutSec int
	if timeoutStr != "" {
		sec, err := strconv.Atoi(timeoutStr)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		timeoutSec = sec
	}

	broker.mux.Lock()
	queue, ok := broker.queues[queueName]

	if !ok {
		queue = NewMessageQueue()
		broker.queues[queueName] = queue
	}
	broker.mux.Unlock()
	queue.mux.Lock()
	if len(queue.message) > 0 {
		msg := queue.message[0]
		queue.message = queue.message[1:]
		queue.mux.Unlock()
		w.Write([]byte(msg))
		return
	} else if timeoutSec > 0 {
		waitChan := &waiter{make(chan string, 1)}
		elem := queue.waiters.PushBack(waitChan)
		timer := time.NewTimer(time.Duration(timeoutSec) * time.Second)
		queue.mux.Unlock()

		select {
		case msg := <-waitChan.ch:
			timer.Stop()
			w.Write([]byte(msg))
			return
		case <-timer.C:
			select {
			case msg := <-waitChan.ch:
				timer.Stop()
				w.Write([]byte(msg))
				return
			default:
				queue.mux.Lock()
				queue.waiters.Remove(elem)
				queue.mux.Unlock()
				w.WriteHeader(404)
				return
			}

		}
	} else if timeoutSec == 0 {
		queue.mux.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

}
func (broker *QueueBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		broker.messGetHandler(w, r)
	case "PUT":
		broker.messPutHandler(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.Int("port", 8080, "Port to listen on")
	flag.Parse()
	addr := fmt.Sprintf(":%d", *port)
	broker := NewQueueBroker()
	http.Handle("/", broker)
	log.Fatal(http.ListenAndServe(addr, nil))
}
