package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	neturl "net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type receivedEvent struct {
	name string
	id   string
	data string
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080/sse", "SSE 服务地址")
	reconnect := flag.Bool("reconnect", true, "连接断开后是否自动重连")
	retry := flag.Duration("retry", 2*time.Second, "自动重连等待时间")
	maxEvents := flag.Int("max-events", 0, "接收指定数量的事件后退出，0 表示不限制")
	flag.Parse()

	parsedURL, err := neturl.ParseRequestURI(*url)
	if err != nil || parsedURL.Host == "" || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") {
		log.Fatal("url 必须是有效的 HTTP 或 HTTPS 地址")
	}
	if *retry < 0 {
		log.Fatal("retry 不能小于 0")
	}
	if *maxEvents < 0 {
		log.Fatal("max-events 不能小于 0")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{}
	lastEventID := ""
	received := 0

	for {
		keepReading, err := consume(ctx, client, *url, &lastEventID, func(event receivedEvent) bool {
			fmt.Printf("event: %s\nid: %s\ndata:\n%s\n\n", event.name, event.id, event.data)
			received++
			return *maxEvents == 0 || received < *maxEvents
		})
		if ctx.Err() != nil {
			return
		}
		if !keepReading && err == nil {
			return
		}
		if !*reconnect {
			if err != nil && !errors.Is(err, io.EOF) {
				log.Fatal(err)
			}
			return
		}
		if err != nil && !errors.Is(err, io.EOF) {
			log.Printf("连接中断：%v", err)
		} else {
			log.Print("连接已关闭")
		}

		timer := time.NewTimer(*retry)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
			log.Printf("正在重新连接 %s", *url)
		}
	}
}

func consume(ctx context.Context, client *http.Client, url string, lastEventID *string, onEvent func(receivedEvent) bool) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("Accept", "text/event-stream")
	request.Header.Set("Cache-Control", "no-cache")
	if *lastEventID != "" {
		request.Header.Set("Last-Event-ID", *lastEventID)
	}

	response, err := client.Do(request)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		return false, fmt.Errorf("服务返回状态 %s", response.Status)
	}
	if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		return false, fmt.Errorf("服务返回了错误的 Content-Type：%s", contentType)
	}
	log.Printf("已连接 %s", url)

	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	eventName := ""
	eventID := ""
	dataLines := make([]string, 0, 1)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if len(dataLines) > 0 {
				name := eventName
				if name == "" {
					name = "message"
				}
				if !onEvent(receivedEvent{name: name, id: eventID, data: strings.Join(dataLines, "\n")}) {
					return false, nil
				}
			}
			eventName = ""
			eventID = ""
			dataLines = dataLines[:0]
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}

		field, value, found := strings.Cut(line, ":")
		if !found {
			value = ""
		} else {
			value = strings.TrimPrefix(value, " ")
		}
		switch field {
		case "event":
			eventName = value
		case "id":
			if !strings.ContainsRune(value, '\x00') {
				eventID = value
				*lastEventID = value
			}
		case "data":
			dataLines = append(dataLines, value)
		}
	}
	if err := scanner.Err(); err != nil {
		return false, err
	}
	return true, io.EOF
}
