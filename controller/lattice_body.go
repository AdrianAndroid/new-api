package controller

import (
	"io"

	"github.com/QuantumNous/new-api/common"

	"github.com/gin-gonic/gin"
)

// captureRequestBody 复读一份请求体。用 NewReader 拿一个独立游标，
// 不动 BodyStorage 自己的 seek 位置，后面任何人再用都不受影响。
//
// 只在 CaptureBody 打开时被调用，且发生在请求收尾，不在转发热路径上；
// 读取量正好等于 Capture 配置的字节上限，超出的部分不读、不复制。
func captureRequestBody(c *gin.Context, limit int) []byte {
	storage, err := common.GetBodyStorage(c)
	if err != nil || storage == nil {
		return nil
	}
	if limit <= 0 {
		return nil
	}
	r, err := storage.NewReader()
	if err != nil {
		return nil
	}
	defer r.Close()
	// 只读需要的那一点：大请求（附件、长上下文）不会因为镜像而多搬一次内存。
	b, err := io.ReadAll(io.LimitReader(r, int64(limit)))
	if err != nil {
		return b
	}
	return b
}
