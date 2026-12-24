package aistudio

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
)

// proxyFailureThreshold 为代理判定不可用前允许的连续网络错误次数
const proxyFailureThreshold = 3

// ProxyPool 把未固定代理的账户按绑定数均衡分配到代理池，代理连续出错后改绑其他可用代理
// 全部导出方法并发安全且接受 nil 接收者；mu 保护 entries 及各条目的健康状态，*Locked 方法须持有 mu
// 加锁顺序：ProxyPool.mu -> AccountPool.mu / Account.runtimeMu；Probe 在锁外并发执行探活
type ProxyPool struct {
	mu           sync.Mutex
	pool         *AccountPool
	entries      []*proxyEntry
	probeVersion uint64 // 配置变更或新一轮检测使在途的旧检测失效
}

// proxyEntry 表示代理池中的一个代理与其健康状态
type proxyEntry struct {
	proxy     string
	down      bool
	failures  int
	checkedAt time.Time
	lastError string
}

// ProxyStatus 表示代理池中一个代理的可用性与同一 IP 的启用账户总数（含固定代理）
type ProxyStatus struct {
	Proxy     string     `json:"proxy"`
	Available bool       `json:"available"`
	Accounts  int        `json:"accounts"`
	CheckedAt *time.Time `json:"checked_at,omitempty"`
	Error     string     `json:"error,omitempty"`
}

// NewProxyPool 创建代理池，proxies 为空时账户使用系统代理或直连
func NewProxyPool(pool *AccountPool, proxies []string) *ProxyPool {
	entries := make([]*proxyEntry, 0, len(proxies))
	for _, proxy := range proxies {
		if proxy = strings.TrimSpace(proxy); proxy != "" {
			entries = append(entries, &proxyEntry{proxy: proxy})
		}
	}
	return &ProxyPool{pool: pool, entries: entries}
}

// Assign 为未固定代理的账户绑定代理：保留指向可用代理的已有绑定，其余账户选绑定数最少的可用代理并写入运行状态，返回绑定变化的账户
func (p *ProxyPool) Assign() ([]string, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.assignLocked(false)
}

// SetProxies 热替换代理池条目并重新分配未固定代理的账户：保留仍在池中代理的健康状态与已有绑定，切回直连时清除账户的代理池绑定；返回实际出口发生变化的账户 ID
func (p *ProxyPool) SetProxies(previousGlobal string, proxies []string) ([]string, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	previousGlobal = strings.TrimSpace(previousGlobal)
	existing := make(map[string]*proxyEntry, len(p.entries))
	for _, entry := range p.entries {
		existing[entry.proxy] = entry
	}
	entries := make([]*proxyEntry, 0, len(proxies))
	for _, proxy := range proxies {
		proxy = strings.TrimSpace(proxy)
		if proxy == "" {
			continue
		}
		if prev := existing[proxy]; prev != nil {
			entries = append(entries, prev)
			continue
		}
		entries = append(entries, &proxyEntry{proxy: proxy})
	}
	p.pool.mu.Lock()
	accounts := slices.Clone(p.pool.accounts)
	before := make(map[string]string, len(accounts))
	for _, account := range accounts {
		if strings.TrimSpace(account.Config.Proxy) != "" {
			continue
		}
		before[account.ID] = account.PoolProxy(previousGlobal)
	}
	p.pool.mu.Unlock()
	p.entries = entries
	p.probeVersion++
	var errs []error
	if len(p.entries) == 0 {
		for _, account := range accounts {
			if _, tracked := before[account.ID]; !tracked {
				continue
			}
			_, err := p.pool.updateRuntime(account.ID, func(current *Account, runtimeState *accountRuntimeState) (bool, func(*Account), error) {
				if current != account || strings.TrimSpace(current.Config.Proxy) != "" || runtimeState.Proxy == "" {
					return false, nil, nil
				}
				runtimeState.Proxy = ""
				return true, nil, nil
			})
			if err != nil {
				errs = append(errs, err)
			}
			account.boundProxy.Store(nil)
		}
	} else if _, err := p.assignLocked(false); err != nil {
		errs = append(errs, err)
	}
	nextGlobal := ""
	if len(p.entries) > 0 {
		nextGlobal = p.entries[0].proxy
	}
	var changed []string
	for _, account := range accounts {
		prev, tracked := before[account.ID]
		if !tracked {
			continue
		}
		if account.PoolProxy(nextGlobal) != prev {
			changed = append(changed, account.ID)
		}
	}
	return changed, errors.Join(errs...)
}

// assignmentPlan 在账户池锁内读取固定代理和活动状态，再单独读取运行状态，避免反转锁序。
func (p *ProxyPool) assignmentPlan(available []string, balance bool) []proxyAssignment {
	loads := newProxyLoads()
	p.pool.mu.Lock()
	plan := make([]proxyAssignment, 0, len(p.pool.accounts))
	for _, account := range p.pool.accounts {
		if fixed := strings.TrimSpace(account.Config.Proxy); fixed != "" {
			if account.Config.Enabled {
				loads.add(fixed)
			}
			continue
		}
		plan = append(plan, proxyAssignment{
			account: account, enabled: account.Config.Enabled,
			busy: account.active > 0 || account.exclusive || account.exclusiveWaiters > 0 || account.authRefreshers > 0,
		})
	}
	p.pool.mu.Unlock()

	valid := make(map[string]bool, len(available))
	for _, proxy := range available {
		valid[proxy] = true
	}
	for i := range plan {
		item := &plan[i]
		account := item.account
		account.runtimeMu.Lock()
		bound := account.runtime.Proxy
		account.runtimeMu.Unlock()
		if bound == "" {
			bound = account.PoolProxy("")
		}
		if !valid[bound] {
			continue
		}
		item.proxy = bound
		if !item.enabled {
			continue
		}
		node := loads.add(bound)
		if balance {
			if item.busy {
				node.busy = append(node.busy, item)
			} else {
				node.idle = append(node.idle, item)
			}
		}
	}
	// 先用无绑定和故障节点上的账户填补缺口，最后才移动仍可用的绑定。
	for i := range plan {
		item := &plan[i]
		if item.proxy == "" {
			item.proxy = loads.least(available)
			if item.enabled {
				loads.add(item.proxy)
			}
		}
	}
	if balance {
		loads.rebalance(available)
	}
	return plan
}

// assignLocked 仅在探测确认可用节点后做全池均衡。普通新增和故障切换保留其他可用绑定。
func (p *ProxyPool) assignLocked(balance bool) ([]string, error) {
	if len(p.entries) == 0 {
		return nil, nil
	}
	plan := p.assignmentPlan(p.availableLocked(), balance)
	var changed []string
	var errs []error
	for _, item := range plan {
		account, chosen := item.account, item.proxy
		previous := account.boundProxy.Load()
		skipped := false
		_, err := p.pool.updateRuntime(account.ID, func(current *Account, runtimeState *accountRuntimeState) (bool, func(*Account), error) {
			// 写入前再次核对，保护分配期间改成手动代理或被替换的账户。
			if current != account || strings.TrimSpace(current.Config.Proxy) != "" {
				skipped = true
				return false, nil, nil
			}
			if runtimeState.Proxy == chosen {
				return false, nil, nil
			}
			runtimeState.Proxy = chosen
			return true, nil, nil
		})
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if skipped {
			continue
		}
		account.boundProxy.Store(&chosen)
		if previous != nil && *previous != chosen {
			changed = append(changed, account.ID)
		}
	}
	return changed, errors.Join(errs...)
}

// loadsLocked 以当前生效的出口统计启用账户，手动设置优先于可能残留的池绑定。
func (p *ProxyPool) loadsLocked() *proxyLoads {
	loads := newProxyLoads()
	p.pool.mu.Lock()
	defer p.pool.mu.Unlock()
	for _, account := range p.pool.accounts {
		if !account.Config.Enabled {
			continue
		}
		if proxy := account.EffectiveProxy(""); proxy != "" {
			loads.add(proxy)
		}
	}
	return loads
}

// Next 返回下一个新账户将绑定的代理，代理池为空时返回空字符串
func (p *ProxyPool) Next() string {
	if p == nil {
		return ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.entries) == 0 {
		return ""
	}
	return p.loadsLocked().least(p.availableLocked())
}

// availableLocked 返回可用代理；全部不可用时返回全部代理
func (p *ProxyPool) availableLocked() []string {
	var available, all []string
	for _, entry := range p.entries {
		all = append(all, entry.proxy)
		if !entry.down {
			available = append(available, entry.proxy)
		}
	}
	if len(available) == 0 {
		return all
	}
	return available
}

// Binding 返回账户当前绑定的代理池代理，账户固定代理或未绑定时返回空字符串
func (p *ProxyPool) Binding(accountID string) string {
	if p == nil {
		return ""
	}
	p.pool.mu.Lock()
	defer p.pool.mu.Unlock()
	account := p.pool.byID[strings.TrimSpace(accountID)]
	if account == nil || strings.TrimSpace(account.Config.Proxy) != "" {
		return ""
	}
	if bound := account.boundProxy.Load(); bound != nil {
		return *bound
	}
	return ""
}

// Available 判断代理是否在当前参与分配的代理中
func (p *ProxyPool) Available(proxy string) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Contains(p.availableLocked(), proxy)
}

// entryLocked 返回代理对应的条目，不在代理池中时返回 nil
func (p *ProxyPool) entryLocked(proxy string) *proxyEntry {
	for _, entry := range p.entries {
		if entry.proxy == proxy {
			return entry
		}
	}
	return nil
}

// ReportFailure 记录经 proxy 发出的请求的网络错误；连续达到阈值且存在其他可用代理时把该代理标为不可用并改绑，返回绑定变化的账户
func (p *ProxyPool) ReportFailure(proxy string, err error) ([]string, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entryLocked(proxy)
	if entry == nil {
		return nil, nil
	}
	entry.failures++
	entry.lastError = err.Error()
	if entry.down || entry.failures < proxyFailureThreshold || !p.otherAvailableLocked(entry) {
		return nil, nil
	}
	entry.down = true
	return p.assignLocked(false)
}

// ReportSuccess 清零 proxy 的连续网络错误
func (p *ProxyPool) ReportSuccess(proxy string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entryLocked(proxy); entry != nil {
		entry.failures = 0
	}
}

func (p *ProxyPool) otherAvailableLocked(target *proxyEntry) bool {
	for _, entry := range p.entries {
		if entry != target && !entry.down {
			return true
		}
	}
	return false
}

// Probe 用 check 逐个检测代理，失败的代理标为不可用，根据检测结果重新均衡可用 IP 的账户总数，返回绑定变化的账户
func (p *ProxyPool) Probe(ctx context.Context, check func(context.Context, string) error) ([]string, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	p.probeVersion++
	version := p.probeVersion
	proxies := make([]string, len(p.entries))
	for index, entry := range p.entries {
		proxies[index] = entry.proxy
	}
	p.mu.Unlock()
	results := make([]error, len(proxies))
	var wait sync.WaitGroup
	for index, proxy := range proxies {
		wait.Go(func() {
			results[index] = check(ctx, proxy)
		})
	}
	wait.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// 热更新和定时检测可能重叠。旧结果不能撤销较新的恢复，也不能向未检测的新节点迁移。
	if version != p.probeVersion {
		return nil, nil
	}
	now := time.Now().UTC()
	for index, entry := range p.entries {
		entry.checkedAt = now
		if results[index] != nil {
			entry.down = true
			entry.lastError = results[index].Error()
			continue
		}
		entry.down = false
		entry.failures = 0
		entry.lastError = ""
	}
	// 全部检测失败时保留原绑定，避免在不可用节点之间搬迁。
	if !slices.ContainsFunc(p.entries, func(e *proxyEntry) bool { return !e.down }) {
		return nil, nil
	}
	return p.assignLocked(true)
}

// Status 返回各代理的可用性和所在 IP 的启用账户总数
func (p *ProxyPool) Status() []ProxyStatus {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	loads := p.loadsLocked()
	statuses := make([]ProxyStatus, 0, len(p.entries))
	for _, entry := range p.entries {
		status := ProxyStatus{Proxy: entry.proxy, Available: !entry.down, Accounts: loads.node(entry.proxy).total, Error: entry.lastError}
		if !entry.checkedAt.IsZero() {
			status.CheckedAt = timePointer(entry.checkedAt)
		}
		statuses = append(statuses, status)
	}
	return statuses
}
