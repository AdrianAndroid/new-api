package controller

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/model"
	latticetrace "github.com/QuantumNous/new-api/pkg/latticetrace"

	"github.com/gin-gonic/gin"
)

// latticeUsageRow 是给 shuttle 同步按钮用的最小字段集：够算渠道×模型用量，
// 不带正文、不带 IP、不带任何用户身份信息。
type latticeUsageRow struct {
	Id               int    `json:"id"`
	RequestId        string `json:"request_id"`
	CreatedAt        int64  `json:"created_at"`
	ChannelId        int    `json:"channel_id"`
	ChannelName      string `json:"channel_name"`
	ModelName        string `json:"model_name"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	Quota            int    `json:"quota"`
	IsStream         bool   `json:"is_stream"`
	UseTime          int    `json:"use_time"`
}

// ExportLatticeUsage 让 shuttle 按游标拉取消费日志，用于补齐实时埋点的遗漏。
// 鉴权用独立的 SyncToken，不共用站长登录态；令牌为空时直接拒绝。
func ExportLatticeUsage(c *gin.Context) {
	cfg := latticetrace.ConfigSnapshot()
	token := strings.TrimSpace(c.GetHeader("Authorization"))
	token = strings.TrimSpace(strings.TrimPrefix(token, "Bearer "))
	if cfg.SyncToken == "" {
		c.JSON(http.StatusForbidden, gin.H{"success": false, "message": "sync token not configured"})
		return
	}
	if token != cfg.SyncToken {
		c.JSON(http.StatusUnauthorized, gin.H{"success": false, "message": "invalid sync token"})
		return
	}

	from := parseInt64Query(c, "from", 0)
	to := parseInt64Query(c, "to", 0)
	cursor := parseInt64Query(c, "cursor", 0)
	limit := int(parseInt64Query(c, "limit", 500))
	if limit <= 0 {
		limit = 500
	}
	if limit > 1000 {
		limit = 1000
	}

	tx := model.LOG_DB.Table("logs").
		Select("logs.id, logs.request_id, logs.created_at, logs.channel_id, COALESCE(channels.name, '') AS channel_name, logs.model_name, logs.prompt_tokens, logs.completion_tokens, logs.quota, logs.is_stream, logs.use_time").
		Joins("LEFT JOIN channels ON channels.id = logs.channel_id").
		Where("logs.type = ?", 2).
		Where("logs.id > ?", cursor)
	if from > 0 {
		tx = tx.Where("logs.created_at >= ?", from)
	}
	if to > 0 {
		tx = tx.Where("logs.created_at <= ?", to)
	}

	rows := make([]latticeUsageRow, 0, limit)
	if err := tx.Order("logs.id asc").Limit(limit).Scan(&rows).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"success": false, "message": err.Error()})
		return
	}

	var earliest int64
	_ = model.LOG_DB.Table("logs").Where("type = ?", 2).Select("COALESCE(MIN(created_at), 0)").Scan(&earliest).Error

	next := int64(0)
	if len(rows) == limit {
		next = int64(rows[len(rows)-1].Id)
	}

	c.JSON(http.StatusOK, gin.H{
		"success":  true,
		"rows":     rows,
		"next":     next,
		"earliest": earliest,
	})
}

func parseInt64Query(c *gin.Context, key string, def int64) int64 {
	raw := strings.TrimSpace(c.Query(key))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return def
	}
	return v
}
