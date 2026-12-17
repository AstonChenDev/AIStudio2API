package aistudio

import (
	"errors"
	"net/http"
	"strings"
	"time"
)

// 订阅不覆盖目标模型与普通 403、地区限制、套餐额度分别处理。复用 model_access
// 的独立键，避免覆盖 Build/Playground 的额度，也兼容严格解码运行状态的旧版本。
const (
	SubscriptionDenialTTL                     = 24 * time.Hour
	SubscriptionDenialReason                  = AccountRejectionKind + ": 当前订阅不包含该模型"
	subscriptionPrefix                        = "subscription:"
	subscriptionDenied       ModelAccessState = "denied"
	subscriptionMessage                       = "subscription does not include access to this model"
)

// SetSubscriptionSwitches 设置每次请求因模型订阅拒绝切换账号的独立上限。
func (p *AccountPool) SetSubscriptionSwitches(limit int) {
	p.subscriptionSwitches.Store(int64(limit))
}

// SubscriptionSwitches 返回当前订阅拒绝换号上限。
func (p *AccountPool) SubscriptionSwitches() int {
	return int(p.subscriptionSwitches.Load())
}

// SubscriptionDenied 只接受上游明确指出订阅不含模型的 403/code 7。
func SubscriptionDenied(err error) bool {
	var rpc *RPCError
	return errors.As(err, &rpc) && rpc.StatusCode == http.StatusForbidden && rpc.Code == 7 &&
		rpc.accessDenial() == nil && strings.Contains(strings.ToLower(rpc.Message), subscriptionMessage)
}

// RecordedSubscriptionDenial 兼容账本中失败尝试的 HTTP 错误和请求终态的 RPC 错误。
func RecordedSubscriptionDenial(message string) bool {
	return (strings.Contains(message, "返回 HTTP 403、协议错误码 7:") ||
		strings.Contains(message, "返回 PERMISSION_DENIED、协议错误码 7:")) &&
		strings.Contains(strings.ToLower(message), subscriptionMessage)
}

func subscriptionKey(account *Account, modelID string) string {
	modelID = strings.TrimPrefix(strings.TrimSpace(modelID), "models/")
	return ModelAccessKey("subscription", canonicalAccountModelID(account, modelID))
}

// SubscriptionScopeModel 返回管理端可单独解除的订阅排除项所对应的模型。
func SubscriptionScopeModel(scope string) (string, bool) {
	return strings.CutPrefix(scope, subscriptionPrefix)
}

func (a *Account) subscription(modelID string) (string, time.Time) {
	if modelID == "" || len(a.runtime.ModelAccess) == 0 {
		return "", time.Time{}
	}
	key := subscriptionKey(a, modelID)
	if access := a.runtime.ModelAccess[key]; access.State == subscriptionDenied {
		return key, access.CheckedAt.Add(SubscriptionDenialTTL)
	}
	return "", time.Time{}
}

func (a *Account) recentModelSuccess(modelID string, now time.Time) bool {
	access := a.runtime.ModelAccess[modelID]
	return access.State == ModelAccessVerified && (access.CheckedAt.After(now.Add(-SubscriptionDenialTTL)) ||
		a.verifiedAt[modelID].After(now.Add(-SubscriptionDenialTTL)))
}

// block 在槽位分配前剔除被拒账户，所有通道共用，套餐复查与额度回退均不能绕过。
func (e *subscriptionExclusions) block(a *Account, modelID string, now time.Time) bool {
	_, until := a.subscription(modelID)
	if !until.After(now) {
		e.available = true
		return false
	}
	if e.earliest.IsZero() || until.Before(e.earliest) {
		e.earliest = until
	}
	return true
}

type subscriptionExclusions struct {
	earliest  time.Time
	available bool
}

func (e subscriptionExclusions) err(modelID string) error {
	if e.available || e.earliest.IsZero() {
		return nil
	}
	return &AllCoolingError{ModelID: modelID, Until: e.earliest, Reason: SubscriptionDenialReason}
}

// MarkSubscriptionDenied 在释放租约前落盘，旧目录代次的结果不得覆盖新资格。
func (l *AccountLease) MarkSubscriptionDenied(modelID string, at time.Time) (time.Time, error) {
	if strings.TrimPrefix(strings.TrimSpace(modelID), "models/") == "" || at.IsZero() {
		return time.Time{}, errors.New("订阅拒绝缺少模型或时间")
	}
	var until time.Time
	_, err := l.pool.updateRuntime(l.account.ID, func(a *Account, state *accountRuntimeState) (bool, func(*Account), error) {
		if l.modelAccessGeneration != a.modelAccessGeneration {
			return false, nil, nil
		}
		key := subscriptionKey(a, modelID)
		if state.ModelAccess[key].CheckedAt.After(at) {
			return false, nil, nil
		}
		until = at.UTC().Add(SubscriptionDenialTTL)
		state.ModelAccess[key] = ModelAccess{State: subscriptionDenied, CheckedAt: at.UTC(), Reason: SubscriptionDenialReason}
		return true, nil, nil
	})
	return until, err
}

// SubscriptionProbe 指示该租约是到期后的首次实际业务请求。
func (l *AccountLease) SubscriptionProbe() bool { return l.subscriptionProbe != "" }

// SubscriptionHistory 保存同一账号、模型最后一次明确被拒及成功的请求结束时间。
type SubscriptionHistory struct {
	Account, Model        string
	DeniedAt, SucceededAt time.Time
}

// SeedSubscriptionDenials 合并账本中的同一账号及模型别名，忽略无法唯一定位的旧标签。
// 按原始拒绝时间计算期限，重复启动不会延长排除或覆盖手工解除、较新的成功记录。
func (p *AccountPool) SeedSubscriptionDenials(entries []SubscriptionHistory, now time.Time) (int, error) {
	p.mu.Lock()
	byLabel := make(map[string]*Account)
	for _, a := range p.accounts {
		label := strings.ToLower(strings.TrimSpace(a.Config.Label))
		if _, duplicate := byLabel[label]; duplicate {
			byLabel[label] = nil
		} else {
			byLabel[label] = a
		}
	}
	grouped := make(map[string]map[string]SubscriptionHistory)
	for _, entry := range entries {
		id := strings.ToLower(strings.TrimSpace(entry.Account))
		if id == "" || strings.TrimSpace(entry.Model) == "" {
			continue
		}
		a := p.byID[id]
		if a == nil {
			a = byLabel[id]
		}
		if a == nil {
			continue
		}
		if grouped[a.ID] == nil {
			grouped[a.ID] = make(map[string]SubscriptionHistory)
		}
		key := subscriptionKey(a, entry.Model)
		item := grouped[a.ID][key]
		if entry.DeniedAt.After(item.DeniedAt) {
			item.DeniedAt = entry.DeniedAt
		}
		if entry.SucceededAt.After(item.SucceededAt) {
			item.SucceededAt = entry.SucceededAt
		}
		grouped[a.ID][key] = item
	}
	p.mu.Unlock()
	total := 0
	var failures []error
	for id, models := range grouped {
		for key, item := range models {
			if item.DeniedAt.After(now) || !item.DeniedAt.Add(SubscriptionDenialTTL).After(now) {
				delete(models, key)
			}
		}
		if len(models) == 0 {
			continue
		}
		added := 0
		updated := false
		_, err := p.updateRuntime(id, func(_ *Account, state *accountRuntimeState) (bool, func(*Account), error) {
			for key, item := range models {
				current := state.ModelAccess[key]
				model, _ := SubscriptionScopeModel(key)
				// 同一请求可能在失败后重试成功。明确的成功优先于同毫秒的拒绝。
				if !item.DeniedAt.After(item.SucceededAt) {
					if current.State == subscriptionDenied && !current.CheckedAt.After(item.SucceededAt) {
						state.ModelAccess[key] = ModelAccess{CheckedAt: item.SucceededAt.UTC()}
						updated = true
					}
					continue
				}
				if !current.CheckedAt.Before(item.DeniedAt) || current.State == subscriptionDenied && current.CheckedAt.Add(SubscriptionDenialTTL).After(now) {
					continue
				}
				if access := state.ModelAccess[model]; access.State == ModelAccessVerified && !access.CheckedAt.Before(item.DeniedAt) {
					continue
				}
				state.ModelAccess[key] = ModelAccess{State: subscriptionDenied, CheckedAt: item.DeniedAt.UTC(), Reason: SubscriptionDenialReason}
				added++
			}
			return updated || added > 0, nil, nil
		})
		if err != nil {
			failures = append(failures, err)
			continue
		}
		total += added
	}
	return total, errors.Join(failures...)
}
