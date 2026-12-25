package aistudio

import (
	"errors"
	"net/http"
	"time"

	appconfig "github.com/Mag1cFall/AIStudio2API/internal/config"
)

// SetDecisionConcurrency 只改变后续选号的容量判断。降低上限不撤销已发出的租约。
func (p *AccountPool) SetDecisionConcurrency(limit int) {
	if limit <= 0 {
		limit = appconfig.DefaultDecisionConcurrency
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.decisionConcurrency != limit {
		p.decisionConcurrency = limit
		p.notifyLocked()
	}
}

// decisionIndex 仅对这两个模型的决策请求启用自适应策略。
func (s *AccountSelection) decisionIndex() int {
	if s.Method == decisionMethod {
		switch s.ModelID {
		case "gemini-decision-1":
			return 0
		case "gemini-decision-2":
			return 1
		}
	}
	return -1
}

const (
	decisionHistoryTTL    = 90 * time.Second
	decisionBurstWindow   = 3 * time.Second
	decisionProbeInterval = 2 * time.Second
	maxDecisionFailures   = 5
)

// decisionHealth 是单账户、单模型的短期记录。与下方模型压力记录一起由池锁保护。
// 只有成功和实际 CreateDecision 的 503 参与，额度、登录和 Worker 状态走原路径。
type decisionHealth struct {
	last        time.Time
	lastSuccess time.Time
	latency     time.Duration
	samples     int
	failures    int
}

// rank 在同等 Worker 就绪程度内降低近期失败或持续偏慢账户的优先级。
// 新账户与正常账户同级，保留轮询机会。降级账户在没有更好选择时仍能使用。
func (h *decisionHealth) rank(now time.Time) int {
	if now.Sub(h.last) >= decisionHistoryTTL {
		return 0
	}
	if h.failures > 0 {
		// 集中故障后优先用近期成功过、连续失败较少的账号试探，
		// 避免最久未用的长期故障账号连续占用恢复机会。
		rank := 1 + h.failures
		if now.Sub(h.lastSuccess) >= decisionHistoryTTL {
			rank += maxDecisionFailures
		}
		return rank
	}
	if h.samples >= 2 && h.latency > 2*time.Second {
		return 1
	}
	return 0
}

// decisionPressure 只在短时间内多个不同账户连续返回 503 时收紧重试。
// 任一成功或一段时间没有新 503 即解除。记录有界，不随请求数增长。
type decisionPressure struct {
	ids       [12]string
	count     int
	since     time.Time
	lastProbe time.Time
}

func (p *decisionPressure) active(now time.Time) bool {
	return p.count == len(p.ids) && now.Sub(p.since) < decisionBurstWindow
}

// probeInterval 仅对免排队的自动选号生效。优先放行近期成功的健康账号，
// 大面积 503 时逐步尝试尚无记录的账号，避免瞬间消耗整池。零值表示不限制。
func (p *decisionPressure) probeInterval(h *decisionHealth, now time.Time) time.Duration {
	if !p.active(now) {
		return 0
	}
	if h.failures > 0 && now.Sub(h.last) < decisionHistoryTTL {
		return decisionProbeInterval
	}
	if now.Sub(h.lastSuccess) >= decisionHistoryTTL {
		return 500 * time.Millisecond
	}
	return 0
}

func (p *decisionPressure) record503(id string, now time.Time) bool {
	if p.active(now) {
		p.since = now
		return true
	}
	if now.Sub(p.since) >= decisionBurstWindow {
		*p = decisionPressure{since: now}
	}
	for _, seen := range p.ids[:p.count] {
		if seen == id {
			return false
		}
	}
	p.ids[p.count] = id
	p.count++
	if p.count == len(p.ids) {
		p.since = now
		return true
	}
	return false
}

// observeDecision 返回本次 503 冷却时间与是否暂停本模型的继续换号。
// 退避按连续失败次数从 2 秒增长至 30 秒，上游明确给出的更长等待时间优先。
func (p *AccountPool) observeDecision(lease *AccountLease, index int, started time.Time, err error) (time.Duration, bool) {
	var rpc *RPCError
	if err != nil && (!errors.As(err, &rpc) || rpc.Method != "CreateDecision" || rpc.StatusCode != http.StatusServiceUnavailable) {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	a := lease.Account()
	if a.modelAccessGeneration != lease.ModelAccessGeneration() || p.byID[a.ID] != a {
		return 0, false
	}
	now := time.Now()
	h := &a.decisionHistory[index]
	if now.Sub(h.last) >= decisionHistoryTTL {
		*h = decisionHealth{}
	}
	h.last = now
	pressure := &p.decisionPressure[index]
	if err == nil {
		*pressure = decisionPressure{}
		h.failures = 0
		elapsed := now.Sub(started)
		if now.Sub(h.lastSuccess) >= decisionHistoryTTL {
			h.samples = 0
			h.latency = elapsed
		} else {
			h.latency += (elapsed - h.latency) / 4
		}
		h.lastSuccess = now
		h.samples++
		return 0, false
	}
	h.failures = min(h.failures+1, maxDecisionFailures)
	delay := min(time.Second<<h.failures, 30*time.Second)
	return max(delay, rpc.RetryDelay), pressure.record503(a.ID, now)
}
