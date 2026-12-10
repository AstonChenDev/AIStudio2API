package aistudio

import (
	"context"
	"net/http"
)

// ErrAccountSlotsUnavailable 表示请求当前拿不到可用的账户槽位。
var ErrAccountSlotsUnavailable = accountSlotsUnavailableError{}

type accountSlotsUnavailableError struct{}

func (accountSlotsUnavailableError) Error() string {
	return "No AI Studio account slot is currently available"
}

func (accountSlotsUnavailableError) HTTPStatus() int { return http.StatusServiceUnavailable }

type requestQueuePolicyKey struct{}

// ContextWithRequestQueuePolicy 为公开请求提供当前的排队开关。
func ContextWithRequestQueuePolicy(ctx context.Context, disabled func() bool) context.Context {
	return context.WithValue(ctx, requestQueuePolicyKey{}, disabled)
}

// RequestQueueDisabled 表示当前请求应立即取得容量或返回错误。
func RequestQueueDisabled(ctx context.Context) bool {
	disabled, _ := ctx.Value(requestQueuePolicyKey{}).(func() bool)
	return disabled != nil && disabled()
}
