package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/dialog"
	"fyne.io/fyne/v2/widget"

	"ssetools/internal/sse"
)

type gui struct {
	app    fyne.App
	window fyne.Window
	server *sse.Server

	addressEntry   *widget.Entry
	startButton    *widget.Button
	stopButton     *widget.Button
	copyButton     *widget.Button
	copyCurlButton *widget.Button
	urlEntry       *widget.Entry
	eventNameEntry *widget.Entry
	eventIDEntry   *widget.Entry
	statusLabel    *widget.Label
	clientsLabel   *widget.Label
	sentLabel      *widget.Label

	manualEntry *widget.Entry
	manualSend  *widget.Button

	scriptEntry    *widget.Entry
	delimiterEntry *widget.Entry
	intervalEntry  *widget.Entry
	intervalsEntry *widget.Entry
	previewLabel   *widget.Label
	playButton     *widget.Button
	cancelButton   *widget.Button
	playProgress   *widget.ProgressBar
	playStatus     *widget.Label

	logEntry *widget.Entry

	playMu        sync.Mutex
	playCancel    context.CancelFunc
	playing       bool
	manualSending bool
}

func newGUI(application fyne.App) *gui {
	g := &gui{
		app:    application,
		window: application.NewWindow("SSE Tools"),
	}
	g.server = sse.NewServer(g.clientsChanged)
	g.server.SetStateChangeHandler(g.serverStoppedUnexpectedly)
	g.build()
	g.window.Resize(fyne.NewSize(1000, 850))
	g.window.SetCloseIntercept(func() {
		g.stopPlayback()
		if err := g.server.Stop(); err != nil {
			fmt.Println(err)
		}
		g.app.Quit()
	})
	return g
}

func (g *gui) build() {
	preferences := g.app.Preferences()
	title := widget.NewLabelWithStyle("SSE 流式数据调试工具", fyne.TextAlignLeading, fyne.TextStyle{Bold: true})
	subtitle := widget.NewLabel("启动服务并连接客户端后，手动或定时向所有客户端广播标准 SSE 事件")
	subtitle.Wrapping = fyne.TextWrapWord

	g.addressEntry = widget.NewEntry()
	g.addressEntry.SetText(preferences.StringWithFallback("server.address", "127.0.0.1:8080"))
	g.addressEntry.SetPlaceHolder("例如 127.0.0.1:8080 或 :8080")
	g.startButton = widget.NewButton("启动服务", g.startServer)
	g.stopButton = widget.NewButton("停止服务", g.stopServer)
	g.stopButton.Disable()
	addressRow := container.NewBorder(
		nil,
		nil,
		widget.NewLabel("监听地址"),
		container.NewHBox(g.startButton, g.stopButton),
		g.addressEntry,
	)

	g.urlEntry = widget.NewEntry()
	g.urlEntry.SetPlaceHolder("服务启动后显示 SSE 连接地址")
	g.urlEntry.Disable()
	g.copyButton = widget.NewButton("复制地址", g.copyURL)
	g.copyCurlButton = widget.NewButton("复制 curl 命令", g.copyCurl)
	g.copyButton.Disable()
	g.copyCurlButton.Disable()
	urlRow := container.NewBorder(nil, nil, widget.NewLabel("SSE 地址"), container.NewHBox(g.copyButton, g.copyCurlButton), g.urlEntry)

	g.eventNameEntry = widget.NewEntry()
	g.eventNameEntry.SetPlaceHolder("可选，例如 message")
	g.eventIDEntry = widget.NewEntry()
	g.eventIDEntry.SetPlaceHolder("可选，同一批事件可使用固定 ID")
	eventNameRow := container.NewBorder(nil, nil, widget.NewLabel("事件名称 event"), nil, g.eventNameEntry)
	eventIDRow := container.NewBorder(nil, nil, widget.NewLabel("事件 ID"), nil, g.eventIDEntry)
	eventFields := container.NewGridWithColumns(2, eventNameRow, eventIDRow)

	g.statusLabel = widget.NewLabel("状态：未启动")
	g.clientsLabel = widget.NewLabel("客户端：0")
	g.sentLabel = widget.NewLabel("已发送：0 段")
	statusRow := container.NewHBox(g.statusLabel, widget.NewSeparator(), g.clientsLabel, widget.NewSeparator(), g.sentLabel)
	serverCard := widget.NewCard("", "", container.NewVBox(title, subtitle, widget.NewSeparator(), addressRow, urlRow, eventFields, statusRow))

	g.manualEntry = widget.NewMultiLineEntry()
	g.manualEntry.SetPlaceHolder("输入一段 SSE 数据。支持多行文本；每次点击发送会生成一个完整 SSE 事件。")
	g.manualEntry.SetMinRowsVisible(12)
	g.manualSend = widget.NewButton("发送这一段", g.sendManual)
	g.manualSend.Disable()
	textExample := widget.NewButton("文本示例", func() {
		g.manualEntry.SetText("你好，这是一段通过 SSE 发送的流式文本。")
	})
	jsonExample := widget.NewButton("JSON 示例", func() {
		g.eventNameEntry.SetText("message")
		g.manualEntry.SetText(`{"id":"chunk-1","choices":[{"delta":{"content":"你好"}}]}`)
	})
	clearManual := widget.NewButton("清空输入", func() { g.manualEntry.SetText("") })
	manualHint := widget.NewLabel("发送对象：所有已连接客户端。多行文本会编码为多个 data 行，并立即刷新到客户端。")
	manualHint.Wrapping = fyne.TextWrapWord
	manualPanel := container.NewBorder(
		container.NewVBox(manualHint, widget.NewSeparator()),
		container.NewHBox(g.manualSend, textExample, jsonExample, clearManual),
		nil,
		nil,
		container.NewPadded(g.manualEntry),
	)

	g.scriptEntry = widget.NewMultiLineEntry()
	g.scriptEntry.SetPlaceHolder("第一段数据\n\n第二段数据\n\n第三段数据")
	g.scriptEntry.SetMinRowsVisible(10)
	g.delimiterEntry = widget.NewEntry()
	g.delimiterEntry.SetText(preferences.StringWithFallback("playback.delimiter", `\n\n`))
	g.delimiterEntry.SetPlaceHolder(`默认 \n\n，也可使用 --- 等自定义文本`)
	g.intervalEntry = widget.NewEntry()
	g.intervalEntry.SetText(preferences.StringWithFallback("playback.interval", "500"))
	g.intervalEntry.SetPlaceHolder("0 到 3600000 毫秒")
	g.intervalsEntry = widget.NewEntry()
	g.intervalsEntry.SetText(preferences.StringWithFallback("playback.intervals", ""))
	g.intervalsEntry.SetPlaceHolder("可选：500,1000,2000，数量为数据段数减 1")
	g.previewLabel = widget.NewLabel("共 0 段")
	g.playProgress = widget.NewProgressBar()
	g.playStatus = widget.NewLabel("尚未开始")
	g.playButton = widget.NewButton("开始定时发送", g.startPlayback)
	g.playButton.Disable()
	g.cancelButton = widget.NewButton("停止发送", g.stopPlayback)
	g.cancelButton.Disable()
	autoExample := widget.NewButton("填入 AI 流式 JSON 示例", g.fillAutoExample)

	delimiterRow := container.NewBorder(nil, nil, widget.NewLabel("分段分隔符"), nil, g.delimiterEntry)
	intervalRow := container.NewBorder(nil, nil, widget.NewLabel("默认间隔（毫秒）"), nil, g.intervalEntry)
	settingsRow := container.NewGridWithColumns(2, delimiterRow, intervalRow)
	intervalsRow := container.NewBorder(nil, nil, widget.NewLabel("各段间隔（毫秒）"), nil, g.intervalsEntry)
	autoHint := widget.NewLabel("第一段立即发送。各段间隔按顺序对应第 1→2、2→3 等相邻数据段，留空则使用默认间隔；支持中英文逗号。")
	autoHint.Wrapping = fyne.TextWrapWord
	autoControls := container.NewVBox(
		autoHint,
		settingsRow,
		intervalsRow,
		container.NewBorder(nil, nil, nil, autoExample, g.previewLabel),
		widget.NewSeparator(),
	)
	autoFooter := container.NewVBox(
		g.playProgress,
		container.NewBorder(nil, nil, container.NewHBox(g.playButton, g.cancelButton), nil, g.playStatus),
	)
	autoPanel := container.NewBorder(autoControls, autoFooter, nil, nil, container.NewPadded(g.scriptEntry))

	g.scriptEntry.OnChanged = func(string) { g.updatePreview() }
	g.delimiterEntry.OnChanged = func(string) { g.updatePreview() }
	g.intervalEntry.OnChanged = func(string) { g.updatePreview() }
	g.intervalsEntry.OnChanged = func(string) { g.updatePreview() }
	g.updatePreview()

	tabs := container.NewAppTabs(
		container.NewTabItem("手动逐段发送", manualPanel),
		container.NewTabItem("预填定时发送", autoPanel),
	)

	g.logEntry = widget.NewMultiLineEntry()
	g.logEntry.SetMinRowsVisible(5)
	g.logEntry.Disable()
	clearLogs := widget.NewButton("清空日志", func() { g.logEntry.SetText("") })
	logCard := widget.NewCard("运行日志（最新在上方）", "", container.NewBorder(nil, nil, nil, clearLogs, g.logEntry))

	g.window.SetContent(container.NewBorder(
		container.NewVBox(serverCard, widget.NewSeparator()),
		logCard,
		nil,
		nil,
		container.NewPadded(tabs),
	))
	g.log("工具已就绪，请先启动服务并让客户端连接 SSE 地址")
}

func (g *gui) startServer() {
	if err := g.server.Start(g.addressEntry.Text); err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	g.app.Preferences().SetString("server.address", strings.TrimSpace(g.addressEntry.Text))
	g.setServerControls(true)
	g.urlEntry.SetText(g.server.URL())
	g.statusLabel.SetText("状态：运行中")
	g.updateSentCount()
	g.log("服务已启动：" + g.server.URL())
}

func (g *gui) stopServer() {
	g.stopPlayback()
	if err := g.server.Stop(); err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	g.setServerControls(false)
	g.statusLabel.SetText("状态：未启动")
	g.log("服务已停止，所有客户端连接已断开")
}

func (g *gui) setServerControls(running bool) {
	if running {
		g.addressEntry.Disable()
		g.startButton.Disable()
		g.stopButton.Enable()
		g.copyButton.Enable()
		g.copyCurlButton.Enable()
	} else {
		g.addressEntry.Enable()
		g.startButton.Enable()
		g.stopButton.Disable()
		g.copyButton.Disable()
		g.copyCurlButton.Disable()
		g.urlEntry.SetText("")
		g.clientsLabel.SetText("客户端：0")
	}
	g.refreshSendButtons()
}

func (g *gui) serverStoppedUnexpectedly(err error) {
	fyne.Do(func() {
		g.stopPlayback()
		g.setServerControls(false)
		g.statusLabel.SetText("状态：异常停止")
		g.log(err.Error())
		dialog.ShowError(err, g.window)
	})
}

func (g *gui) copyURL() {
	url := g.server.URL()
	if url == "" {
		return
	}
	g.window.Clipboard().SetContent(url)
	g.log("已复制 SSE 地址")
}

func (g *gui) copyCurl() {
	url := g.server.URL()
	if url == "" {
		return
	}
	g.window.Clipboard().SetContent("curl -N '" + url + "'")
	g.log("已复制 curl 调试命令")
}

func (g *gui) clientsChanged(count int) {
	fyne.Do(func() {
		g.clientsLabel.SetText(fmt.Sprintf("客户端：%d", count))
		g.refreshSendButtons()
		g.log(fmt.Sprintf("客户端连接状态变化，当前共 %d 个", count))
	})
}

func (g *gui) sendManual() {
	data := g.manualEntry.Text
	if data == "" {
		dialog.ShowError(errors.New("请输入要发送的数据"), g.window)
		return
	}
	if !g.server.Running() {
		dialog.ShowError(sse.ErrNotRunning, g.window)
		return
	}
	if g.server.ClientCount() == 0 {
		dialog.ShowError(sse.ErrNoClients, g.window)
		return
	}

	event := g.eventFor(data)
	g.playMu.Lock()
	g.manualSending = true
	g.playMu.Unlock()
	g.refreshSendButtons()
	go func() {
		err := g.server.BroadcastEvent(event)
		fyne.Do(func() {
			g.playMu.Lock()
			g.manualSending = false
			g.playMu.Unlock()
			g.refreshSendButtons()
			if err != nil {
				g.log("手动发送失败：" + err.Error())
				dialog.ShowError(err, g.window)
				return
			}
			g.updateSentCount()
			g.log("手动发送成功：" + previewText(data))
		})
	}()
}

func (g *gui) eventFor(data string) sse.Event {
	return sse.Event{
		Name: strings.TrimSpace(g.eventNameEntry.Text),
		ID:   strings.TrimSpace(g.eventIDEntry.Text),
		Data: data,
	}
}

func (g *gui) fillAutoExample() {
	g.eventNameEntry.SetText("message")
	g.delimiterEntry.SetText(`\n\n`)
	g.intervalEntry.SetText("500")
	g.intervalsEntry.SetText("500,1000,1500,2000")
	g.scriptEntry.SetText(strings.Join([]string{
		`{"id":"chunk-1","choices":[{"delta":{"content":"你好，"}}]}`,
		`{"id":"chunk-2","choices":[{"delta":{"content":"这是"}}]}`,
		`{"id":"chunk-3","choices":[{"delta":{"content":"模拟的流式响应"}}]}`,
		`{"id":"chunk-4","choices":[{"delta":{},"finish_reason":"stop"}]}`,
		`[DONE]`,
	}, "\n\n"))
}

func (g *gui) defaultInterval() (time.Duration, error) {
	milliseconds, err := strconv.ParseInt(strings.TrimSpace(g.intervalEntry.Text), 10, 64)
	if err != nil || milliseconds < 0 || milliseconds > 3600000 {
		return 0, errors.New("默认间隔必须是 0 到 3600000 之间的整数毫秒数")
	}
	return time.Duration(milliseconds) * time.Millisecond, nil
}

func (g *gui) updatePreview() {
	segments, err := sse.SplitScript(g.scriptEntry.Text, g.delimiterEntry.Text)
	if g.scriptEntry.Text == "" {
		g.previewLabel.SetText("共 0 段")
		return
	}
	if err != nil {
		g.previewLabel.SetText("分段待检查：" + err.Error())
		return
	}
	defaultInterval, err := g.defaultInterval()
	if err != nil {
		g.previewLabel.SetText("间隔待检查：" + err.Error())
		return
	}
	intervals, err := sse.ParseIntervals(g.intervalsEntry.Text, len(segments)-1, defaultInterval)
	if err != nil {
		g.previewLabel.SetText("间隔待检查：" + err.Error())
		return
	}
	if strings.TrimSpace(g.intervalsEntry.Text) == "" {
		g.previewLabel.SetText(fmt.Sprintf("共 %d 段，统一间隔 %d 毫秒", len(segments), defaultInterval.Milliseconds()))
	} else {
		g.previewLabel.SetText(fmt.Sprintf("共 %d 段，已配置 %d 个逐段间隔", len(segments), len(intervals)))
	}
}

func (g *gui) startPlayback() {
	if g.isPlaying() {
		return
	}
	if !g.server.Running() {
		dialog.ShowError(sse.ErrNotRunning, g.window)
		return
	}
	if g.server.ClientCount() == 0 {
		dialog.ShowError(sse.ErrNoClients, g.window)
		return
	}
	segments, err := sse.SplitScript(g.scriptEntry.Text, g.delimiterEntry.Text)
	if err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	defaultInterval, err := g.defaultInterval()
	if err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	intervals, err := sse.ParseIntervals(g.intervalsEntry.Text, len(segments)-1, defaultInterval)
	if err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	eventTemplate := g.eventFor("")
	g.app.Preferences().SetString("playback.delimiter", g.delimiterEntry.Text)
	g.app.Preferences().SetString("playback.interval", strings.TrimSpace(g.intervalEntry.Text))
	g.app.Preferences().SetString("playback.intervals", strings.TrimSpace(g.intervalsEntry.Text))

	ctx, cancel := context.WithCancel(context.Background())
	g.playMu.Lock()
	g.playCancel = cancel
	g.playing = true
	g.playMu.Unlock()

	g.scriptEntry.Disable()
	g.delimiterEntry.Disable()
	g.intervalEntry.Disable()
	g.intervalsEntry.Disable()
	g.eventNameEntry.Disable()
	g.eventIDEntry.Disable()
	g.cancelButton.Enable()
	g.refreshSendButtons()
	g.playProgress.SetValue(0)
	g.playStatus.SetText(fmt.Sprintf("准备发送 %d 段", len(segments)))
	intervalDescription := fmt.Sprintf("统一间隔 %d 毫秒", defaultInterval.Milliseconds())
	if strings.TrimSpace(g.intervalsEntry.Text) != "" {
		intervalDescription = "各段间隔 " + formatIntervals(intervals) + " 毫秒"
	}
	g.log(fmt.Sprintf("开始定时发送，共 %d 段，%s", len(segments), intervalDescription))

	go g.runPlayback(ctx, segments, intervals, eventTemplate)
}

func (g *gui) runPlayback(ctx context.Context, segments []string, intervals []time.Duration, eventTemplate sse.Event) {
	completed := false
	defer func() {
		fyne.Do(func() { g.finishPlayback(completed) })
	}()

	for index, segment := range segments {
		if index > 0 {
			timer := time.NewTimer(intervals[index-1])
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return
			case <-timer.C:
			}
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		event := eventTemplate
		event.Data = segment
		if err := g.server.BroadcastEvent(event); err != nil {
			if ctx.Err() == nil {
				fyne.Do(func() {
					g.log("定时发送中断：" + err.Error())
					dialog.ShowError(err, g.window)
				})
			}
			return
		}

		current := index + 1
		fyne.Do(func() {
			g.updateSentCount()
			g.playProgress.SetValue(float64(current) / float64(len(segments)))
			g.playStatus.SetText(fmt.Sprintf("已发送 %d / %d 段", current, len(segments)))
			g.log(fmt.Sprintf("定时发送第 %d 段成功：%s", current, previewText(segment)))
		})
	}
	completed = true
}

func (g *gui) stopPlayback() {
	g.playMu.Lock()
	cancel := g.playCancel
	g.playMu.Unlock()
	if cancel != nil {
		cancel()
		g.cancelButton.Disable()
		g.playStatus.SetText("正在停止…")
	}
}

func (g *gui) finishPlayback(completed bool) {
	g.playMu.Lock()
	wasPlaying := g.playing
	g.playing = false
	g.playCancel = nil
	g.playMu.Unlock()
	if !wasPlaying {
		return
	}

	g.scriptEntry.Enable()
	g.delimiterEntry.Enable()
	g.intervalEntry.Enable()
	g.intervalsEntry.Enable()
	g.eventNameEntry.Enable()
	g.eventIDEntry.Enable()
	g.cancelButton.Disable()
	g.refreshSendButtons()
	if completed {
		g.playProgress.SetValue(1)
		g.playStatus.SetText("全部数据发送完成")
		g.log("预填数据已全部发送完成")
	} else {
		g.playStatus.SetText("发送已停止或中断")
	}
}

func (g *gui) refreshSendButtons() {
	g.playMu.Lock()
	playing := g.playing
	manualSending := g.manualSending
	g.playMu.Unlock()
	available := g.server.Running() && g.server.ClientCount() > 0
	if available && !playing {
		g.playButton.Enable()
	} else {
		g.playButton.Disable()
	}
	if available && !playing && !manualSending {
		g.manualSend.Enable()
	} else {
		g.manualSend.Disable()
	}
}

func (g *gui) isPlaying() bool {
	g.playMu.Lock()
	defer g.playMu.Unlock()
	return g.playing
}

func (g *gui) updateSentCount() {
	g.sentLabel.SetText(fmt.Sprintf("已发送：%d 段", g.server.SentEvents()))
}

func (g *gui) log(message string) {
	line := fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), message)
	if g.logEntry.Text == "" {
		g.logEntry.SetText(line)
		return
	}
	lines := append([]string{line}, strings.Split(g.logEntry.Text, "\n")...)
	if len(lines) > 120 {
		lines = lines[:120]
	}
	g.logEntry.SetText(strings.Join(lines, "\n"))
}

func formatIntervals(intervals []time.Duration) string {
	values := make([]string, len(intervals))
	for index, interval := range intervals {
		values[index] = strconv.FormatInt(interval.Milliseconds(), 10)
	}
	return strings.Join(values, ",")
}

func previewText(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.ReplaceAll(text, "\n", `\n`)
	runes := []rune(text)
	if len(runes) > 80 {
		return string(runes[:80]) + "…"
	}
	return text
}

func main() {
	application := app.NewWithID("com.ssetools.desktop")
	gui := newGUI(application)
	gui.window.ShowAndRun()
}
