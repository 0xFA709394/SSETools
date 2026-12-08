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

	addressEntry *widget.Entry
	startButton  *widget.Button
	stopButton   *widget.Button
	copyButton   *widget.Button
	urlEntry     *widget.Entry
	statusLabel  *widget.Label
	clientsLabel *widget.Label
	sentLabel    *widget.Label

	manualEntry *widget.Entry
	manualSend  *widget.Button

	scriptEntry    *widget.Entry
	delimiterEntry *widget.Entry
	intervalEntry  *widget.Entry
	previewLabel   *widget.Label
	playButton     *widget.Button
	cancelButton   *widget.Button
	playProgress   *widget.ProgressBar
	playStatus     *widget.Label

	logEntry *widget.Entry

	playMu     sync.Mutex
	playCancel context.CancelFunc
	playing    bool
}

func newGUI(application fyne.App) *gui {
	g := &gui{
		app:    application,
		window: application.NewWindow("SSE Tools"),
	}
	g.server = sse.NewServer(g.clientsChanged)
	g.build()
	g.window.Resize(fyne.NewSize(940, 780))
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
	title := widget.NewLabelWithStyle("SSE 流式数据调试工具", fyne.TextAlignLeading, fyne.TextStyle{Bold: true})
	subtitle := widget.NewLabel("启动本地服务器，通过 GUI 手动或定时向所有已连接客户端发送事件")
	subtitle.Wrapping = fyne.TextWrapWord

	g.addressEntry = widget.NewEntry()
	g.addressEntry.SetText("127.0.0.1:8080")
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
	g.copyButton.Disable()
	urlRow := container.NewBorder(nil, nil, widget.NewLabel("SSE 地址"), g.copyButton, g.urlEntry)

	g.statusLabel = widget.NewLabel("状态：未启动")
	g.clientsLabel = widget.NewLabel("客户端：0")
	g.sentLabel = widget.NewLabel("已发送：0 段")
	statusRow := container.NewHBox(g.statusLabel, widget.NewSeparator(), g.clientsLabel, widget.NewSeparator(), g.sentLabel)

	serverCard := widget.NewCard("", "", container.NewVBox(title, subtitle, widget.NewSeparator(), addressRow, urlRow, statusRow))

	g.manualEntry = widget.NewMultiLineEntry()
	g.manualEntry.SetPlaceHolder("输入一段 SSE 数据。支持多行文本；每次点击发送会生成一个完整 SSE 事件。")
	g.manualEntry.SetMinRowsVisible(13)
	g.manualSend = widget.NewButton("发送这一段", g.sendManual)
	clearManual := widget.NewButton("清空输入", func() { g.manualEntry.SetText("") })
	manualHint := widget.NewLabel("发送对象：所有已连接客户端。数据会自动按 SSE data 字段编码并立即刷新到客户端。")
	manualHint.Wrapping = fyne.TextWrapWord
	manualPanel := container.NewBorder(
		container.NewVBox(manualHint, widget.NewSeparator()),
		container.NewHBox(g.manualSend, clearManual),
		nil,
		nil,
		container.NewPadded(g.manualEntry),
	)

	g.scriptEntry = widget.NewMultiLineEntry()
	g.scriptEntry.SetPlaceHolder("第一段数据\n\n第二段数据\n\n第三段数据")
	g.scriptEntry.SetMinRowsVisible(11)
	g.delimiterEntry = widget.NewEntry()
	g.delimiterEntry.SetText(`\n\n`)
	g.delimiterEntry.SetPlaceHolder(`默认 \n\n，也可使用 --- 等自定义文本`)
	g.intervalEntry = widget.NewEntry()
	g.intervalEntry.SetText("500")
	g.intervalEntry.SetPlaceHolder("0 到 3600000 毫秒")
	g.previewLabel = widget.NewLabel("共 0 段")
	g.playProgress = widget.NewProgressBar()
	g.playStatus = widget.NewLabel("尚未开始")
	g.playButton = widget.NewButton("开始定时发送", g.startPlayback)
	g.cancelButton = widget.NewButton("停止发送", g.stopPlayback)
	g.cancelButton.Disable()

	delimiterRow := container.NewBorder(nil, nil, widget.NewLabel("分段分隔符"), nil, g.delimiterEntry)
	intervalRow := container.NewBorder(nil, nil, widget.NewLabel("段间间隔（毫秒）"), nil, g.intervalEntry)
	settingsRow := container.NewGridWithColumns(2, delimiterRow, intervalRow)
	autoHint := widget.NewLabel("第一段立即发送，之后按设定间隔逐段发送。分隔符支持 \\n、\\r、\\t 转义；多行数据也可放在同一段中。")
	autoHint.Wrapping = fyne.TextWrapWord
	autoControls := container.NewVBox(
		autoHint,
		settingsRow,
		g.previewLabel,
		widget.NewSeparator(),
	)
	autoFooter := container.NewVBox(
		g.playProgress,
		container.NewBorder(nil, nil, container.NewHBox(g.playButton, g.cancelButton), nil, g.playStatus),
	)
	autoPanel := container.NewBorder(autoControls, autoFooter, nil, nil, container.NewPadded(g.scriptEntry))

	g.scriptEntry.OnChanged = func(string) { g.updatePreview() }
	g.delimiterEntry.OnChanged = func(string) { g.updatePreview() }
	g.updatePreview()

	tabs := container.NewAppTabs(
		container.NewTabItem("手动逐段发送", manualPanel),
		container.NewTabItem("预填定时发送", autoPanel),
	)

	g.logEntry = widget.NewMultiLineEntry()
	g.logEntry.SetMinRowsVisible(5)
	g.logEntry.Disable()
	logCard := widget.NewCard("运行日志", "", g.logEntry)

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
	g.addressEntry.Disable()
	g.startButton.Disable()
	g.stopButton.Enable()
	g.copyButton.Enable()
	g.urlEntry.SetText(g.server.URL())
	g.statusLabel.SetText("状态：运行中")
	g.log("服务已启动：" + g.server.URL())
}

func (g *gui) stopServer() {
	g.stopPlayback()
	if err := g.server.Stop(); err != nil {
		dialog.ShowError(err, g.window)
		return
	}
	g.addressEntry.Enable()
	g.startButton.Enable()
	g.stopButton.Disable()
	g.copyButton.Disable()
	g.statusLabel.SetText("状态：未启动")
	g.log("服务已停止，所有客户端连接已断开")
}

func (g *gui) copyURL() {
	url := g.server.URL()
	if url == "" {
		return
	}
	g.window.Clipboard().SetContent(url)
	g.log("已复制 SSE 地址")
}

func (g *gui) clientsChanged(count int) {
	fyne.Do(func() {
		g.clientsLabel.SetText(fmt.Sprintf("客户端：%d", count))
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

	g.manualSend.Disable()
	go func() {
		err := g.server.Broadcast(data)
		fyne.Do(func() {
			if !g.isPlaying() {
				g.manualSend.Enable()
			}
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
	g.previewLabel.SetText(fmt.Sprintf("共 %d 段", len(segments)))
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
	intervalMilliseconds, err := strconv.ParseInt(strings.TrimSpace(g.intervalEntry.Text), 10, 64)
	if err != nil || intervalMilliseconds < 0 || intervalMilliseconds > 3600000 {
		dialog.ShowError(errors.New("段间间隔必须是 0 到 3600000 之间的整数毫秒数"), g.window)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	g.playMu.Lock()
	g.playCancel = cancel
	g.playing = true
	g.playMu.Unlock()

	g.scriptEntry.Disable()
	g.delimiterEntry.Disable()
	g.intervalEntry.Disable()
	g.playButton.Disable()
	g.manualSend.Disable()
	g.cancelButton.Enable()
	g.playProgress.SetValue(0)
	g.playStatus.SetText(fmt.Sprintf("准备发送 %d 段", len(segments)))
	g.log(fmt.Sprintf("开始定时发送，共 %d 段，间隔 %d 毫秒", len(segments), intervalMilliseconds))

	go g.runPlayback(ctx, segments, time.Duration(intervalMilliseconds)*time.Millisecond)
}

func (g *gui) runPlayback(ctx context.Context, segments []string, interval time.Duration) {
	defer fyne.Do(g.finishPlayback)

	for index, segment := range segments {
		if index > 0 {
			timer := time.NewTimer(interval)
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

		if err := g.server.Broadcast(segment); err != nil {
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
}

func (g *gui) stopPlayback() {
	g.playMu.Lock()
	cancel := g.playCancel
	g.playMu.Unlock()
	if cancel != nil {
		cancel()
		fyne.Do(func() {
			g.cancelButton.Disable()
			g.playStatus.SetText("正在停止…")
		})
	}
}

func (g *gui) finishPlayback() {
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
	g.playButton.Enable()
	g.manualSend.Enable()
	g.cancelButton.Disable()
	if g.playProgress.Value < 1 {
		g.playStatus.SetText("发送已停止")
	} else {
		g.playStatus.SetText("全部数据发送完成")
		g.log("预填数据已全部发送完成")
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
	text := g.logEntry.Text
	if text == "" {
		g.logEntry.SetText(line)
		return
	}
	lines := strings.Split(text+"\n"+line, "\n")
	if len(lines) > 120 {
		lines = lines[len(lines)-120:]
	}
	g.logEntry.SetText(strings.Join(lines, "\n"))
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
