package controller

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/latticetrace"

	"github.com/gin-gonic/gin"
)

// latticeTraceConfigView 是回给控制台的配置视图；密钥只回"是否已设置"。
type latticeTraceConfigView struct {
	Enabled     bool   `json:"enabled"`
	Endpoint    string `json:"endpoint"`
	QueueSize   int    `json:"queue_size"`
	TimeoutMs   int    `json:"timeout_ms"`
	ServiceName string `json:"service_name"`
	AuthUser    string `json:"auth_user"`
	HasAuthPass bool   `json:"has_auth_pass"`
	HasToken    bool   `json:"has_token"`
	CaptureBody bool   `json:"capture_body"`
	BodyMaxKB   int    `json:"body_max_kb"`
}

func toLatticeTraceView(cfg latticetrace.Config) latticeTraceConfigView {
	return latticeTraceConfigView{
		Enabled:     cfg.Enabled,
		Endpoint:    cfg.Endpoint,
		QueueSize:   cfg.QueueSize,
		TimeoutMs:   cfg.TimeoutMs,
		ServiceName: cfg.ServiceName,
		AuthUser:    cfg.AuthUser,
		HasAuthPass: cfg.AuthPass != "",
		HasToken:    cfg.AuthToken != "",
		CaptureBody: cfg.CaptureBody,
		BodyMaxKB:   cfg.BodyMaxKB,
	}
}

// GetLatticeTraceConfig 返回当前生效的埋点配置与运行时状态。
func GetLatticeTraceConfig(c *gin.Context) {
	cfg := latticetrace.ConfigSnapshot()
	common.ApiSuccess(c, gin.H{
		"config": toLatticeTraceView(cfg),
		"stats":  latticetrace.StatsSnapshot(),
	})
}

type latticeTraceUpdateRequest struct {
	Enabled       *bool   `json:"enabled"`
	Endpoint      *string `json:"endpoint"`
	QueueSize     *int    `json:"queue_size"`
	TimeoutMs     *int    `json:"timeout_ms"`
	ServiceName   *string `json:"service_name"`
	AuthUser      *string `json:"auth_user"`
	AuthPass      *string `json:"auth_pass"`
	AuthToken     *string `json:"auth_token"`
	CaptureBody   *bool   `json:"capture_body"`
	BodyMaxKB     *int    `json:"body_max_kb"`
	ClearAuthPass bool    `json:"clear_auth_pass"`
	ClearToken    bool    `json:"clear_token"`
}

// UpdateLatticeTraceConfig 写配置并立即生效，不重启容器。
func UpdateLatticeTraceConfig(c *gin.Context) {
	var req latticeTraceUpdateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		common.ApiErrorMsg(c, "请求体格式错误")
		return
	}

	updates := map[string]string{}

	if req.Endpoint != nil {
		ep := strings.TrimSpace(*req.Endpoint)
		if ep != "" && !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			common.ApiErrorMsg(c, "采集端点必须以 http:// 或 https:// 开头")
			return
		}
		updates[latticetrace.OptEndpoint] = ep
	}
	if req.CaptureBody != nil {
		updates[latticetrace.OptCaptureBody] = strconv.FormatBool(*req.CaptureBody)
	}
	if req.BodyMaxKB != nil {
		if *req.BodyMaxKB < 1 || *req.BodyMaxKB > 64 {
			common.ApiErrorMsg(c, "正文上限需在 1–64 KB 之间")
			return
		}
		updates[latticetrace.OptBodyMaxKB] = strconv.Itoa(*req.BodyMaxKB)
	}
	if req.Enabled != nil {
		if *req.Enabled {
			updates[latticetrace.OptEnabled] = "true"
		} else {
			updates[latticetrace.OptEnabled] = "false"
		}
	}
	if req.QueueSize != nil {
		if *req.QueueSize < 16 || *req.QueueSize > 65536 {
			common.ApiErrorMsg(c, "队列容量需在 16 到 65536 之间")
			return
		}
		updates[latticetrace.OptQueueSize] = strconv.Itoa(*req.QueueSize)
	}
	if req.TimeoutMs != nil {
		if *req.TimeoutMs < 100 || *req.TimeoutMs > 30000 {
			common.ApiErrorMsg(c, "上报超时需在 100 到 30000 毫秒之间")
			return
		}
		updates[latticetrace.OptTimeoutMs] = strconv.Itoa(*req.TimeoutMs)
	}
	if req.ServiceName != nil {
		name := strings.TrimSpace(*req.ServiceName)
		if name == "" {
			name = "new-api"
		}
		updates[latticetrace.OptServiceName] = name
	}
	if req.AuthUser != nil {
		updates[latticetrace.OptAuthUser] = strings.TrimSpace(*req.AuthUser)
	}
	if req.AuthPass != nil {
		updates[latticetrace.OptAuthPass] = *req.AuthPass
	}
	if req.AuthToken != nil {
		updates[latticetrace.OptAuthToken] = *req.AuthToken
	}
	if req.ClearAuthPass {
		updates[latticetrace.OptAuthPass] = ""
	}
	if req.ClearToken {
		updates[latticetrace.OptAuthToken] = ""
	}

	for key, value := range updates {
		if err := model.UpdateOption(key, value); err != nil {
			common.ApiError(c, err)
			return
		}
	}
	latticetrace.Reload()

	cfg := latticetrace.ConfigSnapshot()
	if cfg.Enabled && cfg.Endpoint == "" {
		common.ApiSuccess(c, gin.H{
			"config": toLatticeTraceView(cfg),
			"stats":  latticetrace.StatsSnapshot(),
			"notice": "已开启但未填端点，实际不会上报",
		})
		return
	}
	common.ApiSuccess(c, gin.H{
		"config": toLatticeTraceView(cfg),
		"stats":  latticetrace.StatsSnapshot(),
	})
}

// GetLatticeTraceStatus 只返回运行时状态，供页面轮询。
func GetLatticeTraceStatus(c *gin.Context) {
	common.ApiSuccess(c, latticetrace.StatsSnapshot())
}

type latticeTraceProbeRequest struct {
	Endpoint  string `json:"endpoint"`
	TimeoutMs int    `json:"timeout_ms"`
	AuthUser  string `json:"auth_user"`
	AuthPass  string `json:"auth_pass"`
	AuthToken string `json:"auth_token"`
}

// ProbeLatticeTrace 向端点发一个空 batch，判断连通性。不改配置。
func ProbeLatticeTrace(c *gin.Context) {
	var req latticeTraceProbeRequest
	_ = c.ShouldBindJSON(&req)

	cfg := latticetrace.ConfigSnapshot()
	if strings.TrimSpace(req.Endpoint) != "" {
		cfg.Endpoint = strings.TrimSpace(req.Endpoint)
	}
	if strings.HasPrefix(cfg.Endpoint, "http://") == false && strings.HasPrefix(cfg.Endpoint, "https://") == false {
		common.ApiErrorMsg(c, "还没有可用的采集端点")
		return
	}
	if req.TimeoutMs > 0 {
		cfg.TimeoutMs = req.TimeoutMs
	}
	if req.AuthUser != "" {
		cfg.AuthUser = req.AuthUser
	}
	if req.AuthToken != "" {
		cfg.AuthToken = req.AuthToken
	}
	if req.AuthPass != "" {
		cfg.AuthPass = req.AuthPass
	}

	code, latencyMs, err := latticetrace.Probe(cfg)
	if err != nil {
		c.JSON(http.StatusOK, gin.H{
			"success":    false,
			"message":    err.Error(),
			"status":     code,
			"latency_ms": latencyMs,
		})
		return
	}
	common.ApiSuccess(c, gin.H{
		"status":     code,
		"ok":         code >= 200 && code < 300,
		"latency_ms": latencyMs,
	})
}
