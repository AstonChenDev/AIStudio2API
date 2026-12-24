package aistudio

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const (
	proxyA = "http://192.0.2.1:8080"
	proxyB = "socks5://192.0.2.2:1080"
	proxyC = "http://192.0.2.3:8080"
)

func proxyAccount(id, fixed, bound string) *Account {
	config := DefaultAccountConfig(id)
	config.Proxy = fixed
	return &Account{ID: id, Config: config, State: AccountReady, runtime: accountRuntimeState{Proxy: bound}}
}

func proxyPoolForTest(t *testing.T, accounts []*Account, proxies ...string) *ProxyPool {
	t.Helper()
	p := NewProxyPool(NewAccountPool(accounts, 1), proxies)
	if _, err := p.Assign(); err != nil {
		t.Fatal(err)
	}
	return p
}

func probePool(t *testing.T, p *ProxyPool, down ...string) []string {
	t.Helper()
	changed, err := p.Probe(t.Context(), func(_ context.Context, proxy string) error {
		if slices.Contains(down, proxy) {
			return errors.New("offline")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return changed
}

func requireProxyTotals(t *testing.T, p *ProxyPool, want ...int) {
	t.Helper()
	var got []int
	for _, s := range p.Status() {
		got = append(got, s.Accounts)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("accounts by IP = %v, want %v", got, want)
	}
}

func TestProxyPoolRecoveryPreservesFixedAndPersists(t *testing.T) {
	const manual = "socks5://test@192.0.2.1:1080"
	fixed := proxyAccount("manual", manual, proxyC)
	disabled := proxyAccount("disabled", proxyA, "")
	disabled.Config.Enabled = false
	accounts := []*Account{fixed, disabled}
	root := t.TempDir()
	for i := range 8 {
		a := proxyAccount(fmt.Sprint(i), "", "")
		a.Directory = filepath.Join(root, a.ID)
		if err := os.Mkdir(a.Directory, 0700); err != nil {
			t.Fatal(err)
		}
		a.RuntimePath = filepath.Join(a.Directory, runtimeStateName)
		accounts = append(accounts, a)
	}
	p := proxyPoolForTest(t, accounts, proxyA, proxyB, proxyC)
	requireProxyTotals(t, p, 3, 3, 3)
	if changed := probePool(t, p, proxyA); len(changed) != 2 {
		t.Fatalf("failed node should move two automatic accounts, got %v", changed)
	}
	requireProxyTotals(t, p, 1, 4, 4)
	if p.Status()[0].Available || p.Next() == proxyA {
		t.Fatal("failed route still available")
	}
	if changed := probePool(t, p); len(changed) != 2 {
		t.Fatalf("recovery should move only two automatic accounts, got %v", changed)
	}
	requireProxyTotals(t, p, 3, 3, 3)
	if fixed.Config.Proxy != manual || fixed.runtime.Proxy != proxyC || p.Binding(fixed.ID) != "" || disabled.Config.Proxy != proxyA {
		t.Fatal("changed manual account")
	}
	for _, a := range accounts[2:] {
		state, err := readRuntime(a.RuntimePath)
		if err != nil || state.Proxy == "" || state.Proxy != p.Binding(a.ID) {
			t.Fatalf("%s: %v, persisted %q, effective %q", a.ID, err, state.Proxy, p.Binding(a.ID))
		}
	}
	if changed := probePool(t, p); len(changed) != 0 {
		t.Fatalf("stable probe moved %v", changed)
	}
}

func TestProxyPoolCountsByHostAndChoosesHealthyRoute(t *testing.T) {
	const other = "socks5://[::ffff:192.0.2.1]:1080"
	fixed := proxyAccount("pin", "https://user@192.0.2.1:443", proxyB)
	auto := proxyAccount("auto", "", proxyA)
	p := proxyPoolForTest(t, []*Account{fixed, auto}, proxyA, other, proxyB)
	if p.Next() != proxyB {
		t.Fatal("fixed accounts must count when choosing the next IP")
	}
	requireProxyTotals(t, p, 2, 2, 0)
	if changed := probePool(t, p, proxyA); !slices.Equal(changed, []string{"auto"}) || p.Binding("auto") != proxyB {
		t.Fatalf("failed route did not move to the least populated IP: %v", changed)
	}
	requireProxyTotals(t, p, 1, 1, 1)
	if p.Next() != other {
		t.Fatal("available alternate protocol was not used")
	}
	if changed := probePool(t, p, proxyA, other, proxyB); len(changed) != 0 {
		t.Fatal("all-down probe must preserve bindings")
	}
	if changed := probePool(t, p); len(changed) != 0 {
		t.Fatal("already balanced across IPs")
	}
}

func TestProxyPoolExpansionPrefersIdleAndAvoidsChurn(t *testing.T) {
	accounts := []*Account{proxyAccount("busy", "", proxyA), proxyAccount("idle", "", proxyA), proxyAccount("fixed", proxyA, "")}
	accounts[0].active = 1
	p := proxyPoolForTest(t, accounts, proxyA)
	if changed, err := p.SetProxies(proxyA, []string{proxyA, proxyB}); err != nil || len(changed) != 0 {
		t.Fatalf("moved to untested route: %v, %v", changed, err)
	}
	if changed := probePool(t, p); !slices.Equal(changed, []string{"idle"}) {
		t.Fatalf("expected only idle account, got %v", changed)
	}
	requireProxyTotals(t, p, 2, 1)
	if p.Next() != proxyB {
		t.Fatal("new accounts should fill the smaller node")
	}
	if changed := probePool(t, p); len(changed) != 0 {
		t.Fatalf("unnecessary changes: %v", changed)
	}
}

func TestProxyPoolRequestFailuresAndRecovery(t *testing.T) {
	p := proxyPoolForTest(t, []*Account{proxyAccount("pin", proxyA, ""), proxyAccount("one", "", proxyA), proxyAccount("two", "", proxyB), proxyAccount("three", "", proxyB)}, proxyA, proxyB)
	for i := 1; i <= proxyFailureThreshold; i++ {
		changed, err := p.ReportFailure(proxyA, errors.New("offline"))
		if err != nil || (i < proxyFailureThreshold && len(changed) > 0) || (i == proxyFailureThreshold && !slices.Equal(changed, []string{"one"})) {
			t.Fatalf("failure %d: %v, %v", i, changed, err)
		}
	}
	requireProxyTotals(t, p, 1, 3)
	if len(probePool(t, p)) != 1 {
		t.Fatal("expected one move on recovery")
	}
	requireProxyTotals(t, p, 2, 2)
}

// 使用文档保留地址和合成账户，验证高密度节点、固定绑定超出均值以及不能整除的余数。
func TestProxyPoolRebalanceLargeSkew(t *testing.T) {
	var accounts []*Account
	var proxies []string
	for i := range 77 {
		proxy := fmt.Sprintf("http://192.0.2.%d:8000", i+1)
		proxies = append(proxies, proxy)
		fixed, automatic := 6, 0
		switch {
		case i < 9:
			fixed = []int{5, 5, 6, 5, 3, 5, 5, 3, 4}[i]
			automatic = []int{62, 62, 61, 61, 61, 17, 17, 17, 16}[i]
		case i == 9:
			fixed = 14
		case i == 10:
			fixed = 13
		case i < 64:
			fixed = 7
		}
		for range fixed {
			accounts = append(accounts, proxyAccount(fmt.Sprint(len(accounts)), proxy, ""))
		}
		for range automatic {
			accounts = append(accounts, proxyAccount(fmt.Sprint(len(accounts)), "", proxy))
		}
	}
	p := proxyPoolForTest(t, accounts, proxies...)
	changed := probePool(t, p)
	if len(accounts) != 891 || len(changed) != 307 {
		t.Fatalf("accounts %d, moved %d", len(accounts), len(changed))
	}
	for _, id := range changed {
		if p.pool.byID[id].Config.Proxy != "" {
			t.Fatal("changed a fixed account")
		}
	}
	totals := map[int]int{}
	for _, s := range p.Status() {
		totals[s.Accounts]++
	}
	if !maps.Equal(totals, map[int]int{11: 36, 12: 39, 13: 1, 14: 1}) {
		t.Fatalf("unexpected distribution: %v", totals)
	}
	if len(probePool(t, p)) != 0 {
		t.Fatal("balanced distribution must be stable")
	}
}

func TestProxyPoolOverlappingProbesKeepNewerRecovery(t *testing.T) {
	p := proxyPoolForTest(t, []*Account{proxyAccount("first", "", proxyA), proxyAccount("second", "", proxyA)}, proxyA, proxyB)
	probePool(t, p, proxyB)
	started, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		changed, err := p.Probe(t.Context(), func(_ context.Context, proxy string) error {
			if proxy == proxyB {
				close(started)
				<-resume
				return errors.New("old failure")
			}
			return nil
		})
		if len(changed) != 0 {
			err = fmt.Errorf("outdated probe moved accounts %v", changed)
		}
		done <- err
	}()
	<-started
	changed := probePool(t, p)
	close(resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(changed) != 1 || !p.Status()[1].Available {
		t.Fatal("newer recovery was lost")
	}
	requireProxyTotals(t, p, 1, 1)
}

func TestProxyPoolFixedAboveAverageAndDisabledAccounts(t *testing.T) {
	accounts := []*Account{
		proxyAccount("manual1", proxyA, ""), proxyAccount("manual2", proxyA, ""), proxyAccount("manual3", proxyA, ""),
		proxyAccount("manual4", proxyA, ""), proxyAccount("movable", "", proxyA), proxyAccount("restricted", "", proxyB),
		proxyAccount("disabled", "", proxyC),
	}
	accounts[5].State = AccountRestricted
	accounts[5].runtime.Restricted = "test"
	accounts[6].Config.Enabled = false
	p := proxyPoolForTest(t, accounts, proxyA, proxyB, proxyC)
	requireProxyTotals(t, p, 5, 1, 0)
	if changed := probePool(t, p); !slices.Equal(changed, []string{"movable"}) {
		t.Fatalf("moved %v", changed)
	}
	requireProxyTotals(t, p, 4, 1, 1)
	if p.Binding("movable") != proxyC || p.Binding("disabled") != proxyC {
		t.Fatal("unexpected bindings")
	}
	if len(probePool(t, p)) != 0 {
		t.Fatal("fixed accounts caused churn")
	}
}
