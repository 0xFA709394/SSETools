package sse

import (
	"errors"
	"strconv"
	"strings"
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
