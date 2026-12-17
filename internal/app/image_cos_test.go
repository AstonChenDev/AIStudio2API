package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"hash/crc64"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

type cosTestTransport func(*http.Request) (*http.Response, error)

func (f cosTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

var testCOS = config.ImageCOS{
	Bucket: "fixture-1234567890", Region: "ap-guangzhou",
	SecretID: "fixture-id", SecretKey: "fixture-secret",
}

// TestCOSImageUploader 在 HTTP 传输层截获真实 SDK 的请求，核验惰性读取、上传校验与签名地址。
func TestCOSImageUploader(t *testing.T) {
	const key = "images/2026/12/17/fixture.jpg"
	const host = "fixture-1234567890.cos.ap-guangzhou.myqcloud.com"
	raw := bytes.Repeat([]byte{0xab, 0xcd, 0xef, 0xff}, 65537)
	blob := aistudio.NewLazyBlob("image/jpeg", []byte(base64.StdEncoding.EncodeToString(raw)))
	calls := 0
	upload, err := newCOSImageUploader(testCOS, cosTestTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "PUT" || r.URL.Scheme != "https" || r.URL.Host != host || r.URL.Path != "/"+key || r.Header.Get("Authorization") == "" {
			t.Error("unexpected upload endpoint or missing authorization")
		}
		if r.Header.Get("Content-Type") != "image/jpeg" || r.Header.Get("x-cos-acl") != "" || r.ContentLength != int64(len(raw)) {
			t.Error("unexpected object headers")
		}
		if _, ok := r.Context().Deadline(); !ok {
			t.Error("missing upload deadline")
		}
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil || !bytes.Equal(body, raw) {
			t.Error("payload corrupted")
		}
		header := http.Header{}
		header.Set("x-cos-hash-crc64ecma", strconv.FormatUint(crc64.Checksum(body, crc64.MakeTable(crc64.ECMA)), 10))
		return &http.Response{StatusCode: 200, Header: header, Body: http.NoBody, Request: r}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	link, err := upload(t.Context(), key, blob.MIME, blob.NewReader(), int64(blob.Size()))
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(link)
	if err != nil || calls != 1 || u.Host != host || u.Path != "/"+key || u.Scheme != "https" || strings.Contains(link, testCOS.SecretKey) {
		t.Fatal("invalid COS URL")
	}
	params := u.Query()
	if params.Get("q-ak") != testCOS.SecretID || params.Get("q-signature") == "" || params.Get("q-header-list") != "host" {
		t.Fatal("missing signature or host binding")
	}
	start, end, ok := strings.Cut(params.Get("q-sign-time"), ";")
	a, e1 := strconv.ParseInt(start, 10, 64)
	b, e2 := strconv.ParseInt(end, 10, 64)
	if !ok || e1 != nil || e2 != nil || b-a != int64((24*time.Hour)/time.Second) {
		t.Fatal("incorrect signed URL lifetime")
	}
}

func TestCOSImageConfiguration(t *testing.T) {
	if f, err := newCOSImageUploader(config.ImageCOS{}, nil); f != nil || err != nil {
		t.Fatal("COS must be optional")
	}
	for _, cfg := range []config.ImageCOS{
		{Bucket: testCOS.Bucket, Region: testCOS.Region},
		{Bucket: "example.invalid/path", Region: testCOS.Region, SecretID: testCOS.SecretID, SecretKey: testCOS.SecretKey},
		{Bucket: testCOS.Bucket, Region: "gz.example.com", SecretID: testCOS.SecretID, SecretKey: testCOS.SecretKey},
	} {
		if f, err := newCOSImageUploader(cfg, nil); err == nil || f != nil || strings.Contains(err.Error(), testCOS.SecretKey) {
			t.Fatal("invalid or incomplete settings accepted")
		}
	}
}

func TestCOSUploadFailure(t *testing.T) {
	f, err := newCOSImageUploader(testCOS, cosTestTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 403, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code><Message>fixture-secret</Message></Error>")), Request: r}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	put := func(ctx context.Context) (string, error) {
		return f(ctx, "images/test.png", "image/png", strings.NewReader("data"), 4)
	}
	if s, err := put(t.Context()); s != "" || err == nil || strings.Contains(err.Error(), testCOS.SecretKey) {
		t.Fatal("failed upload signed a URL or leaked the SDK error")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := put(ctx); err != context.Canceled {
		t.Fatal("request cancellation was lost")
	}
}
