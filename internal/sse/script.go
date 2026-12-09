package sse

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func SplitScript(script, delimiter string) ([]string, error) {
	delimiter, err := DecodeDelimiter(delimiter)
	if err != nil {
		return nil, err
	}
	if delimiter == "" {
		return nil, errors.New("分段分隔符不能为空")
	}
	if script == "" {
		return nil, errors.New("预填数据不能为空")
	}

	parts := strings.Split(script, delimiter)
	segments := make([]string, 0, len(parts))
	for _, part := range parts {
		if part != "" {
			segments = append(segments, part)
		}
	}
	if len(segments) == 0 {
		return nil, errors.New("没有可发送的数据段")
	}
	return segments, nil
}

func DecodeDelimiter(delimiter string) (string, error) {
	quoted := `"` + strings.ReplaceAll(delimiter, `"`, `\"`) + `"`
	decoded, err := strconv.Unquote(quoted)
	if err != nil {
		return "", errors.New("分段分隔符格式无效，可使用 \\n、\\r、\\t 和 \\\\ 转义")
	}
	return decoded, nil
}

func ParseIntervals(value string, count int, defaultInterval time.Duration) ([]time.Duration, error) {
	if count < 0 {
		return nil, errors.New("间隔数量不能小于 0")
	}
	if strings.TrimSpace(value) == "" {
		intervals := make([]time.Duration, count)
		for index := range intervals {
			intervals[index] = defaultInterval
		}
		return intervals, nil
	}
	if count == 0 {
		return nil, errors.New("只有 1 段数据，不需要设置各段间隔")
	}

	parts := strings.Split(strings.ReplaceAll(value, "，", ","), ",")
	if len(parts) != count {
		return nil, fmt.Errorf("当前需要 %d 个各段间隔，实际填写了 %d 个", count, len(parts))
	}
	intervals := make([]time.Duration, count)
	for index, part := range parts {
		milliseconds, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil || milliseconds < 0 || milliseconds > 3600000 {
			return nil, fmt.Errorf("第 %d 个间隔必须是 0 到 3600000 之间的整数毫秒数", index+1)
		}
		intervals[index] = time.Duration(milliseconds) * time.Millisecond
	}
	return intervals, nil
}
