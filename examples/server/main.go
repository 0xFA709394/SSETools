package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"ssetools/internal/sse"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8080", "监听地址")
	interval := flag.Duration("interval", 800*time.Millisecond, "相邻事件的发送间隔")
	eventName := flag.String("event", "message", "SSE 事件名称")
	idPrefix := flag.String("id-prefix", "demo", "自动生成的 SSE 事件 ID 前缀")
	count := flag.Int("count", 0, "发送事件总数，0 表示持续循环发送")
	customData := flag.String("data", "", "自定义发送内容，使用分隔符拆分；为空时使用内置 AI JSON 示例")
	delimiter := flag.String("delimiter", `\n\n`, "自定义内容的分段分隔符")
	flag.Parse()

	if *interval <= 0 {
		log.Fatal("interval 必须大于 0")
	}
	if *count < 0 {
		log.Fatal("count 不能小于 0")
	}

	segments := []string{
		`{"id":"chunk-1","choices":[{"delta":{"content":"你好，"}}]}`,
		`{"id":"chunk-2","choices":[{"delta":{"content":"这是独立服务端"}}]}`,
		`{"id":"chunk-3","choices":[{"delta":{"content":"发送的流式响应"}}]}`,
		`{"id":"chunk-4","choices":[{"delta":{},"finish_reason":"stop"}]}`,
		`[DONE]`,
	}
	if *customData != "" {
		var err error
		segments, err = sse.SplitScript(*customData, *delimiter)
		if err != nil {
			log.Fatal(err)
		}
	}

	server := sse.NewServer(func(clients int) {
		log.Printf("客户端数量变化：%d", clients)
	})
	if err := server.Start(*address); err != nil {
		log.Fatal(err)
	}
	defer server.Stop()
	log.Printf("SSE 服务已启动：%s", server.URL())
	log.Printf("客户端示例：go run ./examples/client -url %s", server.URL())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	sent := 0
	for {
		select {
		case <-ctx.Done():
			log.Println("收到退出信号，正在关闭服务")
			return
		case <-ticker.C:
			if server.ClientCount() == 0 {
				continue
			}
			event := sse.Event{
				Name: *eventName,
				ID:   *idPrefix + "-" + strconv.Itoa(sent+1),
				Data: segments[sent%len(segments)],
			}
			if err := server.BroadcastEvent(event); err != nil {
				if !errors.Is(err, sse.ErrNoClients) {
					log.Printf("发送失败：%v", err)
				}
				continue
			}
			sent++
			log.Printf("已发送第 %d 个事件给 %d 个客户端", sent, server.ClientCount())
			if *count > 0 && sent >= *count {
				fmt.Printf("已发送 %d 个事件，示例服务结束\n", sent)
				return
			}
		}
	}
}
