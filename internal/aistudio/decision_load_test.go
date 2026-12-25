package aistudio

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// 固定到达时间和上游故障窗口，用真实的选号、重试、冷却与租约路径，仅替换 Google 网络。
// 用同一文件在旧提交运行可对照日志中的成功数、调用数、首次恢复时间和请求耗时。
func TestDecisionLoad(t *testing.T) {
	for _, model := range []string{decisionOne.ModelID, decisionTwo.ModelID} {
		for _, scenario := range []string{"healthy", "outage", "persistent", "partial", "quota"} {
			t.Run(model+"/"+scenario, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ids := make([]string, 32)
					for i := range ids {
						ids[i] = fmt.Sprintf("account-%02d", i)
					}
					ctx, service, workers, req := decisionRoutingFixture(t, ids...)
					req.Model = model
					start := time.Now()
					workers.opening = func(id string) error {
						busy := scenario == "persistent" || scenario == "outage" && time.Since(start) < 3*time.Second ||
							scenario == "partial" && id < ids[8]
						time.Sleep(5 * time.Millisecond)
						workers.afterSend = nil
						if busy {
							workers.afterSend = &RPCError{Method: "CreateDecision", StatusCode: 503, Code: 14, Message: "unavailable"}
						} else if scenario == "quota" {
							workers.afterSend = &RPCError{Method: "CreateDecision", StatusCode: 429, RetryDelay: time.Hour}
						}
						return nil
					}
					const requests = 160
					var succeeded int
					var durations []time.Duration
					var firstOK time.Duration
					for i := range requests {
						time.Sleep(start.Add(time.Duration(i) * 250 * time.Millisecond).Sub(time.Now()))
						before := time.Now()
						_, err := service.CreateDecision(ctx, req)
						durations = append(durations, time.Since(before))
						if err == nil {
							if succeeded == 0 {
								firstOK = time.Since(start)
							}
							succeeded++
						} else if !errors.Is(err, ErrAccountSlotsUnavailable) && !UpstreamHighDemand(err) && !decisionQuotaError(err) {
							t.Fatal(err)
						}
					}
					slices.Sort(durations)
					calls := len(workers.sent)
					t.Logf("success=%d/%d calls=%d firstOK=%s p95=%s max=%s", succeeded, requests, calls, firstOK, durations[requests*95/100-1], durations[requests-1])
					switch scenario {
					case "healthy":
						if succeeded != requests || calls != requests {
							t.Fatal("healthy traffic lost or retried")
						}
					case "outage":
						if succeeded < 140 || firstOK > 5*time.Second || calls-succeeded > len(ids) {
							t.Fatal("short outage depleted the pool or caused excessive retries")
						}
					case "partial":
						if succeeded != requests || calls > requests+8 {
							t.Fatal("repeatedly selected failing accounts despite healthy capacity")
						}
					case "quota":
						if succeeded != 0 || calls != len(ids) {
							t.Fatal("retried before quota reset")
						}
					case "persistent":
						if succeeded != 0 || calls > 2*len(ids) {
							t.Fatal("false success or retry storm during outage")
						}
					}
				})
			})
		}
	}
}

func decisionQuotaError(err error) bool {
	var rpc *RPCError
	return errors.As(err, &rpc) && rpc.StatusCode == http.StatusTooManyRequests
}

// mixedDecisionTransport 同时注入部分账号额度耗尽、个别账号持续失败和两次模型级故障。
// 每次按调用时刻和账号编号给出结果，不依赖新旧实现的选号或重试次数。
type mixedDecisionTransport struct {
	ProtectedTransport
	start time.Time
	calls atomic.Int32
}

func (m *mixedDecisionTransport) DoProtectedDecision(ctx context.Context, r DecisionRequest, rpc RPCRequest) (*RPCResponse, error) {
	m.calls.Add(1)
	at := time.Since(m.start)
	var id int
	if _, err := fmt.Sscanf(r.AccountID, "account-%03d", &id); err != nil {
		return nil, err
	}
	time.Sleep(time.Duration(95+id%11) * time.Millisecond)
	switch {
	case id%13 == 0:
		return nil, &RPCError{Method: "CreateDecision", StatusCode: 429, RetryDelay: 5 * time.Minute}
	case id%7 == 0 || at >= 5*time.Second && at < 10*time.Second || at >= 20*time.Second && at < 23*time.Second:
		return nil, &RPCError{Method: "CreateDecision", StatusCode: 503, Code: 14}
	default:
		return (&decisionTestTransport{}).DoProtectedDecision(ctx, r, rpc)
	}
}

// TestDecisionMixedLoad 两个模型合计 40 请求/秒。短故障后不能让一直出错的账号连续占用恢复探测。
func TestDecisionMixedLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ids := make([]string, 96)
		for i := range ids {
			ids[i] = fmt.Sprintf("account-%03d", i)
		}
		ctx, service, _, req := decisionRoutingFixture(t, ids...)
		upstream := &mixedDecisionTransport{start: time.Now()}
		service.client.protected = upstream
		const n = 1200
		var wg sync.WaitGroup
		var ok [2]atomic.Int32
		for i := range n {
			time.Sleep(upstream.start.Add(time.Duration(i) * 25 * time.Millisecond).Sub(time.Now()))
			wg.Go(func() {
				r := req
				if i%2 == 0 {
					r.Model = decisionOne.ModelID
				}
				if _, err := service.CreateDecision(ctx, r); err == nil {
					ok[i%2].Add(1)
				} else if !errors.Is(err, ErrAccountSlotsUnavailable) && !UpstreamHighDemand(err) && !decisionQuotaError(err) {
					t.Errorf("unexpected error: %v", err)
				}
			})
		}
		wg.Wait()
		total := ok[0].Load() + ok[1].Load()
		t.Logf("success=%d/%d decision1=%d decision2=%d calls=%d", total, n, ok[0].Load(), ok[1].Load(), upstream.calls.Load())
		// 可用窗口合计 22 秒，每模型有 440 次机会，给恢复探测和并发调度留下余量。
		if ok[0].Load() < 350 || ok[1].Load() < 350 || upstream.calls.Load()-total > 4*int32(len(ids)) {
			t.Error("slow recovery or excessive retries")
		}
	})
}
