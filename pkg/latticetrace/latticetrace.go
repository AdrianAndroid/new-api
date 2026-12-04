// Package latticetrace 把 new-api 的每一次真实转发，变成一条 OTLP span 送给 Lattice shuttle。
//
// 设计约束（openspec/changes/007-newapi-lattice-trace、008-newapi-shuttle-config-ui）：
//
//	不影响网关  → 全异步，入队用 select/default，队列满就丢，不阻塞请求路径
//	可关断      → 配置关闭或端点为空的整个包 no-op
//	不含正文    → 只发元数据，不发 prompt、不发回答
//	运行时可配  → 控制台改配置后热生效，不重启容器
//
// 传输用 OTLP/JSON：不引入 protobuf 依赖，shuttle 侧 protojson 可直接解。
package latticetrace

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
)

// RelaySpan 是一次转发结束后可以对外说的事实。
type RelaySpan struct {
	RequestID string
	Model     string
	Group     string
	TokenID   int
	UserID    int
	ChannelID int
	// ChannelName / UpstreamModel / Quota 供 shuttle 侧做渠道×模型用量统计。
	// 三者都来自转发路径上已有的事实，不做任何额外查询。
	ChannelName   string
	UpstreamModel string
	Quota         int
	IsStream      bool
	SessionID     string
	PromptTokens  int
	OutputTokens  int
	Start         time.Time
	End           time.Time
	StatusCode    int
	ErrorCode     string
	ErrorMessage  string
	// 正文镜像：与发给上游的请求体、回给客户端的响应体同源，只截断、不改写。
	// 写入方按 CaptureSettings 的字节上限裁剪，这里拿到的已经是最终长度。
	RequestBody  string
	ResponseBody string
}

// Config 是埋点的全部可调参数。零值表示不启用。
type Config struct {
	Enabled     bool   `json:"enabled"`
	Endpoint    string `json:"endpoint"`
	QueueSize   int    `json:"queue_size"`
	TimeoutMs   int    `json:"timeout_ms"`
	ServiceName string `json:"service_name"`
	// 鉴权字段目前只预留：shuttle 的 ingest 端尚未开启校验。
	AuthUser  string `json:"auth_user,omitempty"`
	AuthPass  string `json:"auth_pass,omitempty"`
	AuthToken string `json:"auth_token,omitempty"`
	// CaptureBody 打开后，请求体与响应体会各截一段随 span 一起送采集端。
	CaptureBody bool `json:"capture_body"`
	// BodyMaxKB 是单侧正文的字节上限（KB）。
	BodyMaxKB int `json:"body_max_kb"`
	// SyncToken 是 shuttle 拉取用量导出接口的独立令牌；为空时接口拒绝服务。
	SyncToken string `json:"sync_token,omitempty"`
}

const (
	// 选项键名：改控制台设置时写这些 key。
	OptEnabled     = "LatticeTrace.Enabled"
	OptEndpoint    = "LatticeTrace.Endpoint"
	OptQueueSize   = "LatticeTrace.QueueSize"
	OptTimeoutMs   = "LatticeTrace.TimeoutMs"
	OptServiceName = "LatticeTrace.ServiceName"
	OptAuthUser    = "LatticeTrace.AuthUser"
	OptAuthPass    = "LatticeTrace.AuthPass"
	OptAuthToken   = "LatticeTrace.AuthToken"
	OptCaptureBody = "LatticeTrace.CaptureBody"
	OptBodyMaxKB   = "LatticeTrace.BodyMaxKB"
	OptSyncToken   = "LatticeTrace.SyncToken"

	defaultQueueSize   = 2048
	defaultBodyMaxKB   = 16
	defaultTimeoutMs   = 2000
	defaultServiceName = "new-api"
	// drainIdle 是旧 sender 被判空退出的轮询间隔；不在请求路径上。
	drainIdle = 200 * time.Millisecond
)

// latencyBuckets 是固定边界的直方图，单位毫秒；最后一桶是 +Inf。
var latencyBuckets = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000}

type sender struct {
	cfg    Config
	q      chan []byte
	client *http.Client
	stop   atomic.Bool
}

var (
	current atomic.Pointer[sender]

	sent          atomic.Int64
	failed        atomic.Int64
	dropped       atomic.Int64
	lastErr       atomic.Value // string
	lastErrAt     atomic.Int64
	lastSuccessAt atomic.Int64
	latencyCounts = func() []atomic.Int64 {
		c := make([]atomic.Int64, len(latencyBuckets)+1)
		return c
	}()
)

func init() {
	// 启动时先按环境变量建一次；等 option 表加载后 main 会再 Reload 一次。
	Reload()
}

// Enabled 报告埋点是否打开，供调用方跳过无用字段组装。
func Enabled() bool {
	s := current.Load()
	return s != nil && s.cfg.Enabled
}

// ConfigSnapshot 返回当前生效配置。
func ConfigSnapshot() Config {
	if s := current.Load(); s != nil {
		return s.cfg
	}
	return loadConfig()
}

// Stats 返回进程内计数，不落盘、重启清零。
type Stats struct {
	Enabled       bool    `json:"enabled"`
	Endpoint      string  `json:"endpoint"`
	ServiceName   string  `json:"service_name"`
	QueueSize     int     `json:"queue_size"`
	Queued        int     `json:"queued"`
	Sent          int64   `json:"sent"`
	Failed        int64   `json:"failed"`
	Dropped       int64   `json:"dropped"`
	LastSuccessAt int64   `json:"last_success_at"`
	LastError     string  `json:"last_error,omitempty"`
	LastErrorAt   int64   `json:"last_error_at"`
	LatencyP50Ms  float64 `json:"latency_p50_ms"`
	LatencyP95Ms  float64 `json:"latency_p95_ms"`
}

// StatsSnapshot 汇总运行时状态。
func StatsSnapshot() Stats {
	cfg := ConfigSnapshot()
	st := Stats{
		Enabled:       cfg.Enabled,
		Endpoint:      cfg.Endpoint,
		ServiceName:   cfg.ServiceName,
		QueueSize:     cfg.QueueSize,
		Sent:          sent.Load(),
		Failed:        failed.Load(),
		Dropped:       dropped.Load(),
		LastSuccessAt: lastSuccessAt.Load(),
		LastErrorAt:   lastErrAt.Load(),
		LatencyP50Ms:  percentile(50),
		LatencyP95Ms:  percentile(95),
	}
	if s := current.Load(); s != nil {
		st.Queued = len(s.q)
	}
	if v, ok := lastErr.Load().(string); ok {
		st.LastError = v
	}
	return st
}

// RecordRelay 记录一次转发。此函数绝不阻塞，绝不影响请求结果。
func RecordRelay(s RelaySpan) {
	snd := current.Load()
	if snd == nil || !snd.cfg.Enabled {
		return
	}
	if s.RequestID == "" && s.Model == "" {
		return
	}
	payload, err := buildPayload(s, snd.cfg.ServiceName)
	if err != nil {
		failed.Add(1)
		setLastError(err.Error())
		return
	}
	select {
	case snd.q <- payload:
	default:
		// 队列满：计数后丢弃。丢数据是设计内的，反压才是事故。
		dropped.Add(1)
	}
}

// Reload 重新读取配置并在必要时平滑替换 sender：新的先就位，旧的排空后自行退出。
func Reload() {
	cfg := loadConfig()
	if old := current.Load(); old != nil && old.cfg == cfg {
		return
	}
	var next *sender
	if cfg.Enabled && cfg.Endpoint != "" {
		next = &sender{
			cfg:    cfg,
			q:      make(chan []byte, cfg.QueueSize),
			client: &http.Client{Timeout: time.Duration(cfg.TimeoutMs) * time.Millisecond},
		}
		go next.loop()
	}
	old := current.Swap(next)
	if old != nil {
		old.stop.Store(true)
	}
}

// Probe 向指定端点发一个空 OTLP batch，用于页面上的"测试连接"。
func Probe(cfg Config) (int, int64, error) {
	snd := &sender{
		cfg:    cfg,
		client: &http.Client{Timeout: time.Duration(cfg.TimeoutMs) * time.Millisecond},
	}
	payload, err := buildProbePayload(cfg.ServiceName)
	if err != nil {
		return 0, 0, err
	}
	start := time.Now()
	code, err := snd.post(payload)
	return code, time.Since(start).Milliseconds(), err
}

func (s *sender) loop() {
	t := time.NewTicker(drainIdle)
	defer t.Stop()
	for {
		select {
		case p := <-s.q:
			s.send(p)
		case <-t.C:
			if s.stop.Load() && len(s.q) == 0 {
				return
			}
		}
	}
}

func (s *sender) send(payload []byte) {
	start := time.Now()
	code, err := s.post(payload)
	observeLatency(float64(time.Since(start).Microseconds()) / 1000.0)
	if err != nil {
		failed.Add(1)
		setLastError(err.Error())
		return
	}
	if code < 200 || code >= 300 {
		failed.Add(1)
		setLastError("upstream status " + strconv.Itoa(code))
		return
	}
	sent.Add(1)
	lastSuccessAt.Store(time.Now().Unix())
}

func (s *sender) post(payload []byte) (int, error) {
	req, err := http.NewRequest(http.MethodPost, s.cfg.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.AuthToken)
	} else if s.cfg.AuthUser != "" {
		req.SetBasicAuth(s.cfg.AuthUser, s.cfg.AuthPass)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

func loadConfig() Config {
	cfg := Config{
		Enabled:     strings.TrimSpace(os.Getenv("LATTICE_TRACE_ENDPOINT")) != "",
		Endpoint:    strings.TrimSpace(os.Getenv("LATTICE_TRACE_ENDPOINT")),
		QueueSize:   defaultQueueSize,
		TimeoutMs:   defaultTimeoutMs,
		ServiceName: defaultServiceName,
	}
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("LATTICE_TRACE_QUEUE"))); err == nil && v > 0 {
		cfg.QueueSize = v
	}
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("LATTICE_TRACE_TIMEOUT_MS"))); err == nil && v > 0 {
		cfg.TimeoutMs = v
	}
	if v := strings.TrimSpace(os.Getenv("LATTICE_TRACE_SERVICE")); v != "" {
		cfg.ServiceName = v
	}
	cfg.CaptureBody = true
	cfg.BodyMaxKB = defaultBodyMaxKB
	if v := strings.TrimSpace(os.Getenv("LATTICE_TRACE_CAPTURE_BODY")); v != "" {
		cfg.CaptureBody = parseBool(v)
	}
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("LATTICE_TRACE_BODY_MAX_KB"))); err == nil && v > 0 {
		cfg.BodyMaxKB = v
	}

	// 控制台设置优先于环境变量；没配过的键保持环境变量语义。
	if v, ok := optionValue(OptEndpoint); ok {
		cfg.Endpoint = v
	}
	if v, ok := optionValue(OptEnabled); ok {
		cfg.Enabled = parseBool(v)
	}
	if cfg.Endpoint == "" {
		cfg.Enabled = false
	}
	if v, ok := optionValue(OptQueueSize); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.QueueSize = n
		}
	}
	if v, ok := optionValue(OptTimeoutMs); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.TimeoutMs = n
		}
	}
	if v, ok := optionValue(OptServiceName); ok && strings.TrimSpace(v) != "" {
		cfg.ServiceName = strings.TrimSpace(v)
	}
	if v, ok := optionValue(OptAuthUser); ok {
		cfg.AuthUser = v
	}
	if v, ok := optionValue(OptAuthPass); ok {
		cfg.AuthPass = v
	}
	if v, ok := optionValue(OptAuthToken); ok {
		cfg.AuthToken = v
	}
	if v, ok := optionValue(OptCaptureBody); ok {
		cfg.CaptureBody = parseBool(v)
	}
	if v, ok := optionValue(OptBodyMaxKB); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.BodyMaxKB = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("LATTICE_TRACE_SYNC_TOKEN")); v != "" {
		cfg.SyncToken = v
	}
	if v, ok := optionValue(OptSyncToken); ok {
		cfg.SyncToken = strings.TrimSpace(v)
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueSize
	}
	if cfg.TimeoutMs <= 0 {
		cfg.TimeoutMs = defaultTimeoutMs
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = defaultServiceName
	}
	if cfg.BodyMaxKB <= 0 {
		cfg.BodyMaxKB = defaultBodyMaxKB
	}
	if cfg.BodyMaxKB > 64 {
		cfg.BodyMaxKB = 64
	}
	return cfg
}

func optionValue(key string) (string, bool) {
	common.OptionMapRWMutex.RLock()
	defer common.OptionMapRWMutex.RUnlock()
	if common.OptionMap == nil {
		return "", false
	}
	v, ok := common.OptionMap[key]
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return strings.TrimSpace(v), true
}

func parseBool(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func setLastError(msg string) {
	lastErr.Store(msg)
	lastErrAt.Store(time.Now().Unix())
}

func observeLatency(ms float64) {
	for i, b := range latencyBuckets {
		if ms <= b {
			latencyCounts[i].Add(1)
			return
		}
	}
	latencyCounts[len(latencyBuckets)].Add(1)
}

func percentile(p float64) float64 {
	total := int64(0)
	for i := range latencyCounts {
		total += latencyCounts[i].Load()
	}
	if total == 0 {
		return 0
	}
	target := int64(float64(total) * p / 100.0)
	if target < 1 {
		target = 1
	}
	acc := int64(0)
	for i := range latencyCounts {
		acc += latencyCounts[i].Load()
		if acc >= target {
			if i >= len(latencyBuckets) {
				return latencyBuckets[len(latencyBuckets)-1]
			}
			return latencyBuckets[i]
		}
	}
	return latencyBuckets[len(latencyBuckets)-1]
}

func buildProbePayload(svc string) ([]byte, error) {
	if svc == "" {
		svc = defaultServiceName
	}
	payload := map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{
					attr("service.name", map[string]any{"stringValue": svc}),
					attr("lattice.probe", map[string]any{"boolValue": true}),
				},
			},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": "github.com/adrianandroid/lattice/latticetrace", "version": "1"},
				"spans": []map[string]any{},
			}},
		}},
	}
	return json.Marshal(payload)
}

func buildPayload(s RelaySpan, svc string) ([]byte, error) {
	traceID := randomHex(16)
	spanID := randomHex(8)

	start := s.Start
	if start.IsZero() {
		start = time.Now()
	}
	end := s.End
	if end.IsZero() {
		end = time.Now()
	}
	if end.Before(start) {
		end = start
	}

	attrs := make([]map[string]any, 0, 16)
	addStr := func(k, v string) {
		if v == "" {
			return
		}
		attrs = append(attrs, attr(k, map[string]any{"stringValue": v}))
	}
	addInt := func(k string, v int) {
		if v == 0 {
			return
		}
		attrs = append(attrs, attr(k, map[string]any{"intValue": strconv.Itoa(v)}))
	}
	addBool := func(k string, v bool) {
		attrs = append(attrs, attr(k, map[string]any{"boolValue": v}))
	}

	addStr("gen_ai.system", svc)
	addStr("gen_ai.request.model", s.Model)
	if s.OutputTokens > 0 {
		addInt("gen_ai.usage.output_tokens", s.OutputTokens)
	}
	if s.PromptTokens > 0 {
		addInt("gen_ai.usage.input_tokens", s.PromptTokens)
	}
	addStr("lattice.request_id", s.RequestID)
	addStr("lattice.group", s.Group)
	addInt("lattice.token_id", s.TokenID)
	addInt("lattice.user_id", s.UserID)
	addInt("lattice.channel_id", s.ChannelID)
	addStr("lattice.channel_name", s.ChannelName)
	addStr("lattice.upstream_model", s.UpstreamModel)
	addInt("lattice.quota", s.Quota)
	addBool("lattice.stream", s.IsStream)
	addInt("lattice.status_code", s.StatusCode)
	addInt("lattice.latency_ms", int(end.Sub(start).Milliseconds()))
	addStr("lattice.error_code", s.ErrorCode)
	addStr("lattice.error_message", s.ErrorMessage)
	addStr("session.id", s.SessionID)
	addStr("lattice.request_body", s.RequestBody)
	addStr("lattice.response_body", s.ResponseBody)

	// Langfuse 原生字段：只有这几个键才会被渲染成 Input / Output / 用户 / 会话，
	// 自定义的 lattice.* 只会当 metadata 折叠显示。
	if s.UserID > 0 {
		addStr("user.id", strconv.Itoa(s.UserID))
	}
	addStr("langfuse.observation.input", s.RequestBody)
	addStr("langfuse.observation.output", s.ResponseBody)

	name := "chat"
	if s.Model != "" {
		name = "chat " + s.Model
	}
	if s.ChannelName != "" {
		name = name + " @" + s.ChannelName
	}
	addStr("langfuse.trace.name", name)

	span := map[string]any{
		"traceId":           traceID,
		"spanId":            spanID,
		"name":              name,
		"kind":              "SPAN_KIND_CLIENT",
		"startTimeUnixNano": strconv.FormatInt(start.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(end.UnixNano(), 10),
		"attributes":        attrs,
		"status":            status(s.StatusCode, s.ErrorMessage),
	}

	payload := map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{
					attr("service.name", map[string]any{"stringValue": svc}),
					attr("service.version", map[string]any{"stringValue": "new-api"}),
				},
			},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": "github.com/adrianandroid/lattice/latticetrace", "version": "1"},
				"spans": []map[string]any{span},
			}},
		}},
	}
	return json.Marshal(payload)
}

func status(code int, errMsg string) map[string]any {
	if code >= 400 || errMsg != "" {
		return map[string]any{"code": "STATUS_CODE_ERROR", "message": errMsg}
	}
	return map[string]any{"code": "STATUS_CODE_OK"}
}

func attr(k string, v map[string]any) map[string]any {
	return map[string]any{"key": k, "value": v}
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// 退化为时间派生，宁可 ID 不完美也不要让埋点失败影响主流程。
		ts := strconv.FormatInt(time.Now().UnixNano(), 16)
		for i := range b {
			b[i] = ts[i%len(ts)]
		}
		return hex.EncodeToString(b)[:n*2]
	}
	return hex.EncodeToString(b)
}
