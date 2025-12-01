package middleware

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/songquanpeng/one-api/common/config"
	"github.com/songquanpeng/one-api/common/ctxkey"
)

// merchantSemaphores 保存每个 merchant_code 对应的并发信号量。
// 单机版实现：每个 merchant_code 一个有缓冲的 channel，容量即为并发上限。
var (
	merchantSemaphores = make(map[string]chan struct{})
	semMu              sync.Mutex
)

// getMerchantSemaphore 返回对应 merchant_code 的信号量，不存在则按当前并发上限创建。
func getMerchantSemaphore(merchantCode string, limit int) chan struct{} {
	semMu.Lock()
	defer semMu.Unlock()

	if ch, ok := merchantSemaphores[merchantCode]; ok {
		return ch
	}
	ch := make(chan struct{}, limit)
	merchantSemaphores[merchantCode] = ch
	return ch
}

// getMerchantLimit 返回指定 merchant_code 的并发上限。
// 优先从系统配置 OptionMap["MerchantConcurrency"] 中读取（JSON 格式），未配置则使用默认值。
func getMerchantLimit(merchantCode string) int {
	const defaultLimit = 10
	if merchantCode == "" {
		return defaultLimit
	}

	raw, ok := config.OptionMap["MerchantConcurrency"]
	if !ok || raw == "" {
		return defaultLimit
	}

	limits := make(map[string]int)
	if err := json.Unmarshal([]byte(raw), &limits); err != nil {
		// 配置格式异常时回退到默认值，避免影响请求
		return defaultLimit
	}

	if v, ok := limits[merchantCode]; ok && v > 0 {
		return v
	}
	return defaultLimit
}

// GroupConcurrentLimit 按 merchant_code（ctxkey.MerchantCode）限制并发数量。
// 如果当前机构的并发超过上限，则请求会在此处等待可用名额，超过等待时间将返回 429。
func GroupConcurrentLimit() gin.HandlerFunc {
	return func(c *gin.Context) {
		merchantCode := c.GetString(ctxkey.MerchantCode)
		if merchantCode == "" {
			// 没有机构号信息则直接放行，避免误伤其他入口
			c.Next()
			return
		}

		limit := getMerchantLimit(merchantCode)
		if limit <= 0 {
			// 不做并发限制
			c.Next()
			return
		}

		sem := getMerchantSemaphore(merchantCode, limit)

		// 使用请求上下文控制等待时间，避免无限阻塞
		ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
		defer cancel()

		select {
		case sem <- struct{}{}:
			// 拿到名额，确保请求结束时释放
			defer func() {
				<-sem
			}()
			c.Next()
		case <-ctx.Done():
			// 等待超时仍未拿到名额，返回并发过高错误
			c.JSON(http.StatusTooManyRequests, gin.H{
				"success": false,
				"message": "当前机构并发请求过多，请稍后重试",
			})
			c.Abort()
			return
		}
	}
}
