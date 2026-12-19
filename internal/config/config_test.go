package config

import "testing"

// TestValidateProxyCredentials 验证代理 URL 接受账号密码并拒绝空用户名
func TestValidateProxyCredentials(t *testing.T) {
	for _, value := range []string{"http://user:secret@127.0.0.1:8080", "socks5://user:secret@127.0.0.1:1080"} {
		if err := ValidateProxy(value); err != nil {
			t.Errorf("ValidateProxy(%q) = %v", value, err)
		}
	}
	if err := ValidateProxy("http://:secret@127.0.0.1:8080"); err == nil {
		t.Error("空用户名被接受")
	}
}

// TestParseModelFailover 验证故障转移映射支持多项配置并拒绝自映射与重复源模型。
func TestParseModelFailover(t *testing.T) {
	mapping, err := ParseModelFailover("gemini-4-hydrogen:gemini-helium, gemini-4-neon:gemini-4-carbon")
	if err != nil {
		t.Fatalf("ParseModelFailover() error = %v", err)
	}
	if len(mapping) != 2 || mapping[0].Alias != "gemini-4-hydrogen" || mapping[0].Model != "gemini-helium" {
		t.Fatalf("unexpected mapping: %#v", mapping)
	}
	for _, value := range []string{
		"gemini-4-hydrogen:gemini-4-hydrogen",
		"gemini-4-hydrogen:gemini-helium,gemini-4-hydrogen:gemini-4-carbon",
		"gemini-4-hydrogen",
	} {
		if _, err := ParseModelFailover(value); err == nil {
			t.Errorf("ParseModelFailover(%q) accepted invalid mapping", value)
		}
	}
}

func TestParseModelFailoverMode(t *testing.T) {
	for value, want := range map[string]string{"": "final", "FINAL": "final", "first": "first"} {
		got, err := ParseModelFailoverMode(value)
		if err != nil || got != want {
			t.Fatalf("ParseModelFailoverMode(%q) = %q, %v, want %q", value, got, err, want)
		}
	}
	if _, err := ParseModelFailoverMode("always"); err == nil {
		t.Fatal("invalid failover mode accepted")
	}
}
