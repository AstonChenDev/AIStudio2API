package aistudio

import (
	"net/netip"
	"net/url"
	"strings"
)

// proxyHost 按代理主机合并负载。协议、认证和端口仍由具体连接使用。
// 域名只做规范化，分配时不发起 DNS 或公网 IP 查询。
func proxyHost(proxy string) string {
	u, err := url.Parse(proxy)
	if err != nil || u.Hostname() == "" {
		return proxy
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	return host
}

// proxyLoad 是一个 IP 的启用账户总数。只有自动绑定的账户能参与迁移。
type proxyLoad struct {
	total int
	idle  []*proxyAssignment
	busy  []*proxyAssignment
}

// proxyLoads 按主机统计总数，在同一主机内按完整代理 URL 分摊连接。
type proxyLoads struct {
	hosts  map[string]*proxyLoad
	routes map[string]*proxyLoad
	counts map[string]int
}

func newProxyLoads() *proxyLoads {
	return &proxyLoads{
		hosts:  make(map[string]*proxyLoad),
		routes: make(map[string]*proxyLoad),
		counts: make(map[string]int),
	}
}

func (l *proxyLoads) node(proxy string) *proxyLoad {
	if n := l.routes[proxy]; n != nil {
		return n
	}
	key := proxyHost(proxy)
	n := l.hosts[key]
	if n == nil {
		n = &proxyLoad{}
		l.hosts[key] = n
	}
	l.routes[proxy] = n
	return n
}

func (l *proxyLoads) add(proxy string) *proxyLoad {
	n := l.node(proxy)
	n.total++
	l.counts[proxy]++
	return n
}

// least 只从可用 URL 中选择，负载相同时按配置顺序打破平局。
func (l *proxyLoads) least(available []string) string {
	chosen := available[0]
	for _, proxy := range available[1:] {
		n, best := l.node(proxy), l.node(chosen)
		if n.total < best.total || n == best && l.counts[proxy] < l.counts[chosen] {
			chosen = proxy
		}
	}
	return chosen
}

type proxyAssignment struct {
	account *Account
	proxy   string
	enabled bool
	busy    bool
}

// rebalance 只从有可迁移账户的最重节点向最轻节点移动。差一个时保留原绑定，
// 固定账户本身超出均值的节点不再分入账户。每次移动同时减小一份过载和一份缺口。
func (l *proxyLoads) rebalance(available []string) {
	for {
		dest := l.least(available)
		minimum := l.node(dest).total
		var from *proxyLoad
		for _, proxy := range available {
			n := l.node(proxy)
			if n.total <= minimum+1 || len(n.idle)+len(n.busy) == 0 {
				continue
			}
			if from == nil || n.total > from.total || n.total == from.total && len(from.idle) == 0 && len(n.idle) > 0 {
				from = n
			}
		}
		if from == nil {
			return
		}
		candidates := &from.idle
		if len(*candidates) == 0 {
			candidates = &from.busy
		}
		move := (*candidates)[0]
		*candidates = (*candidates)[1:]
		from.total--
		l.counts[move.proxy]--
		move.proxy = dest
		l.add(dest)
	}
}
