package latticetrace

import (
	"bytes"
	"strings"

	"github.com/gin-gonic/gin"
)

// CaptureWriter 是响应写入的旁路：原样写给客户端，同时留一份（最多 limit 字节）。
//
// 只在 CaptureBody 打开时套上，属于「观测」而不是「改写」——写入顺序、字节数、
// 错误都直接来自底层 writer，业务代码感觉不到它存在。
type CaptureWriter struct {
	gin.ResponseWriter
	buf   bytes.Buffer
	limit int
}

// NewCaptureWriter 包装底层 writer；limit <= 0 时退回默认上限。
func NewCaptureWriter(w gin.ResponseWriter, limit int) *CaptureWriter {
	if limit <= 0 {
		limit = defaultBodyMaxKB * 1024
	}
	return &CaptureWriter{ResponseWriter: w, limit: limit}
}

func (w *CaptureWriter) capture(p []byte) {
	if w.buf.Len() >= w.limit {
		return
	}
	if room := w.limit - w.buf.Len(); len(p) > room {
		w.buf.Write(p[:room])
		return
	}
	w.buf.Write(p)
}

func (w *CaptureWriter) Write(p []byte) (int, error) {
	w.capture(p)
	return w.ResponseWriter.Write(p)
}

// WriteString 必须单独覆盖：内嵌接口的这个方法会绕过 Write 直接写底层。
func (w *CaptureWriter) WriteString(s string) (int, error) {
	w.capture([]byte(s))
	return w.ResponseWriter.WriteString(s)
}

// Body 返回已捕获的响应字节。
func (w *CaptureWriter) Body() []byte { return w.buf.Bytes() }

// CaptureSettings 报告是否镜像正文，以及单侧字节上限。
func CaptureSettings() (bool, int) {
	cfg := ConfigSnapshot()
	if !cfg.Enabled || !cfg.CaptureBody {
		return false, 0
	}
	return true, cfg.BodyMaxKB * 1024
}

// SkipModel 判断这个模型是否不该镜像正文。
//
// 向量模型的响应是一坨浮点数，发过去只是白白占带宽和面板位置。
func SkipModel(model string) bool {
	m := strings.ToLower(model)
	return strings.Contains(m, "embed")
}

// Truncate 把字节裁到上限，并在末尾标出被截掉多少字节。
func Truncate(b []byte, limit int) string {
	if limit <= 0 || len(b) <= limit {
		return string(b)
	}
	return string(b[:limit]) + "...(truncated " + itoa(len(b)-limit) + "B)"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
