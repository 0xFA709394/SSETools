package sse

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrAlreadyRunning   = errors.New("SSE 服务已经启动")
	ErrNotRunning       = errors.New("SSE 服务尚未启动")
	ErrNoClients        = errors.New("当前没有已连接的客户端")
	ErrSlowClient       = errors.New("客户端接收缓冲区已满，已断开慢客户端")
	ErrUnsupportedReply = errors.New("当前连接不支持流式响应")
)

type Event struct {
	Name string
	ID   string
	Data string
}

type Server struct {
	mu              sync.RWMutex
	httpServer      *http.Server
	listener        net.Listener
	clients         map[*client]struct{}
	running         bool
	onClientsChange func(int)
	onStateChange   func(error)
	handlers        sync.WaitGroup
	sentEvents      atomic.Uint64
}

type client struct {
	queue chan []byte
	done  chan struct{}
}

func NewServer(onClientsChange func(int)) *Server {
	return &Server{
		clients:         make(map[*client]struct{}),
		onClientsChange: onClientsChange,
	}
}

func (s *Server) SetStateChangeHandler(callback func(error)) {
	s.mu.Lock()
	s.onStateChange = callback
	s.mu.Unlock()
}

func (s *Server) Start(address string) error {
	address = strings.TrimSpace(address)
	if address == "" {
		return errors.New("监听地址不能为空")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return ErrAlreadyRunning
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("监听 %s 失败: %w", address, err)
	}

	httpServer := &http.Server{
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       0,
	}
	s.httpServer = httpServer
	s.listener = listener
	s.running = true
	s.sentEvents.Store(0)

	go func() {
		serveErr := httpServer.Serve(listener)
		s.mu.Lock()
		if s.httpServer != httpServer {
			s.mu.Unlock()
			return
		}
		s.running = false
		s.httpServer = nil
		s.listener = nil
		callback := s.onStateChange
		s.mu.Unlock()

		_ = httpServer.Close()
		s.handlers.Wait()
		if callback != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			callback(fmt.Errorf("SSE 服务异常停止: %w", serveErr))
		}
	}()
	return nil
}

func (s *Server) Stop() error {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return nil
	}
	httpServer := s.httpServer
	s.running = false
	s.httpServer = nil
	s.listener = nil
	s.mu.Unlock()

	err := httpServer.Close()
	s.handlers.Wait()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("停止 SSE 服务失败: %w", err)
	}
	return nil
}

func (s *Server) Running() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.running
}

func (s *Server) Address() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) URL() string {
	address := s.Address()
	if address == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "http://" + address + "/sse"
	}
	if host == "" || host == "::" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/sse"
}

func (s *Server) ClientCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.clients)
}

func (s *Server) SentEvents() uint64 {
	return s.sentEvents.Load()
}

func (s *Server) Broadcast(data string) error {
	return s.BroadcastEvent(Event{Data: data})
}

func (s *Server) BroadcastEvent(event Event) error {
	payload, err := FormatSSEEvent(event)
	if err != nil {
		return err
	}

	s.mu.RLock()
	if !s.running {
		s.mu.RUnlock()
		return ErrNotRunning
	}
	clients := make([]*client, 0, len(s.clients))
	for connectedClient := range s.clients {
		clients = append(clients, connectedClient)
	}
	s.mu.RUnlock()

	if len(clients) == 0 {
		return ErrNoClients
	}

	delivered := 0
	slowClients := 0
	for _, connectedClient := range clients {
		select {
		case <-connectedClient.done:
			continue
		default:
		}

		select {
		case connectedClient.queue <- payload:
			delivered++
		case <-connectedClient.done:
		default:
			s.removeClient(connectedClient)
			slowClients++
		}
	}
	if delivered > 0 {
		s.sentEvents.Add(1)
	}
	if slowClients > 0 {
		return fmt.Errorf("%w（本次 %d 个）", ErrSlowClient, slowClients)
	}
	if delivered == 0 {
		return ErrNoClients
	}
	return nil
}

func FormatEvent(data string) []byte {
	payload, _ := FormatSSEEvent(Event{Data: data})
	return payload
}

func FormatSSEEvent(event Event) ([]byte, error) {
	if strings.ContainsAny(event.Name, "\r\n") {
		return nil, errors.New("事件名称不能包含换行符")
	}
	if strings.ContainsAny(event.ID, "\r\n\x00") {
		return nil, errors.New("事件 ID 不能包含换行符或 NUL 字符")
	}

	data := strings.ReplaceAll(event.Data, "\r\n", "\n")
	data = strings.ReplaceAll(data, "\r", "\n")
	var payload strings.Builder
	if event.Name != "" {
		payload.WriteString("event: ")
		payload.WriteString(event.Name)
		payload.WriteByte('\n')
	}
	if event.ID != "" {
		payload.WriteString("id: ")
		payload.WriteString(event.ID)
		payload.WriteByte('\n')
	}
	for _, line := range strings.Split(data, "\n") {
		payload.WriteString("data: ")
		payload.WriteString(line)
		payload.WriteByte('\n')
	}
	payload.WriteByte('\n')
	return []byte(payload.String()), nil
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/sse", s.handleSSE)
	mux.HandleFunc("/health", func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			writer.Header().Set("Allow", http.MethodGet)
			http.Error(writer, "仅支持 GET 请求", http.StatusMethodNotAllowed)
			return
		}
		writer.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"status":  "ok",
			"clients": s.ClientCount(),
			"sent":    s.SentEvents(),
		})
	})
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintln(writer, "SSE Tools 服务运行中。SSE 地址: /sse，健康检查: /health")
	})
	return mux
}

func (s *Server) handleSSE(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Access-Control-Allow-Origin", "*")
	writer.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	writer.Header().Set("Access-Control-Allow-Headers", "Accept, Cache-Control, Last-Event-ID")
	if request.Method == http.MethodOptions {
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", "GET, OPTIONS")
		http.Error(writer, "仅支持 GET 请求", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := writer.(http.Flusher)
	if !ok {
		http.Error(writer, ErrUnsupportedReply.Error(), http.StatusInternalServerError)
		return
	}

	connectedClient := &client{
		queue: make(chan []byte, 256),
		done:  make(chan struct{}),
	}
	if !s.addClient(connectedClient) {
		http.Error(writer, ErrNotRunning.Error(), http.StatusServiceUnavailable)
		return
	}
	defer func() {
		s.removeClient(connectedClient)
		s.handlers.Done()
	}()

	writer.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-cache, no-transform")
	writer.Header().Set("Connection", "keep-alive")
	writer.Header().Set("X-Accel-Buffering", "no")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(http.StatusOK)
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case payload := <-connectedClient.queue:
			if _, err := writer.Write(payload); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := writer.Write([]byte(": keep-alive\n\n")); err != nil {
				return
			}
			flusher.Flush()
		case <-connectedClient.done:
			return
		case <-request.Context().Done():
			return
		}
	}
}

func (s *Server) addClient(connectedClient *client) bool {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return false
	}
	s.handlers.Add(1)
	s.clients[connectedClient] = struct{}{}
	count := len(s.clients)
	callback := s.onClientsChange
	s.mu.Unlock()

	if callback != nil {
		callback(count)
	}
	return true
}

func (s *Server) removeClient(connectedClient *client) {
	s.mu.Lock()
	if _, exists := s.clients[connectedClient]; !exists {
		s.mu.Unlock()
		return
	}
	delete(s.clients, connectedClient)
	close(connectedClient.done)
	count := len(s.clients)
	callback := s.onClientsChange
	s.mu.Unlock()

	if callback != nil {
		callback(count)
	}
}
