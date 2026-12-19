package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

func TestModelFailoverLookup(t *testing.T) {
	service := &trackedService{}
	service.SetRequestPolicy(nil, []config.ModelAlias{{Alias: "gemini-4-hydrogen", Model: "gemini-helium"}}, "final", 1)

	if got, ok := service.failoverModel("models/gemini-4-hydrogen"); !ok || got != "gemini-helium" {
		t.Fatalf("failoverModel() = %q, %v", got, ok)
	}
	if got, ok := service.failoverModel("gemini-helium"); ok || got != "" {
		t.Fatalf("unexpected failover for unmapped model: %q, %v", got, ok)
	}
}

func TestModelFailoverEligible(t *testing.T) {
	var rpcUnavailable = &aistudio.RPCError{StatusCode: http.StatusServiceUnavailable, Message: "upstream unavailable"}
	var rpcInvalid = &aistudio.RPCError{StatusCode: http.StatusBadRequest, Message: "invalid request"}
	var cooling = &aistudio.AllCoolingError{ModelID: "gemini-4-hydrogen", Until: time.Now().Add(time.Minute)}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "server error", err: rpcUnavailable, want: true},
		{name: "all cooling", err: cooling, want: true},
		{name: "no slot", err: aistudio.ErrAccountSlotsUnavailable, want: true},
		{name: "no eligible account", err: aistudio.ErrNoEligibleAccount, want: true},
		{name: "invalid request", err: fmt.Errorf("wrapped: %w", aistudio.ErrInvalidArgument), want: false},
		{name: "bad request", err: rpcInvalid, want: false},
		{name: "cancelled", err: context.Canceled, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := modelFailoverEligible(context.Background(), tt.err); got != tt.want {
				t.Fatalf("modelFailoverEligible() = %v, want %v", got, tt.want)
			}
		})
	}
	if modelFailoverEligible(context.Background(), errors.New("plain error")) {
		t.Fatal("plain error unexpectedly triggers failover")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !modelFailoverEligible(ctx, &upstreamIdleError{timeout: time.Minute}) {
		t.Fatal("idle timeout should trigger a fresh failover attempt")
	}
}
