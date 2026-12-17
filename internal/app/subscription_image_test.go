package app

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
)

// 内存中的图片、上游和上传替身，保留 HTTP 路由、选号、错误处理及实际交付编码。
func TestSubscriptionImageRoutes(t *testing.T) {
	var fixture bytes.Buffer
	if err := png.Encode(&fixture, image.NewNRGBA(image.Rect(0, 0, 16, 16))); err != nil {
		t.Fatal(err)
	}
	const link = "https://bucket.example/images/test.png"
	for _, route := range []string{"gemini", "generations", "edits"} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stream=%v", route, stream), func(t *testing.T) {
				s, f := subscriptionService(t, 6, 4)
				f.png = fixture.Bytes()
				var uploads atomic.Int32
				handler := api.NewHandler(s, api.Config{APIKeys: func() string { return "" }, RequestQueueDisabled: func() bool { return true },
					UploadImage: func(_ context.Context, _ string, _ string, body io.Reader, _ int64) (string, error) {
						uploads.Add(1)
						_, err := io.Copy(io.Discard, body)
						return link, err
					},
				})
				var body bytes.Buffer
				path := "/v1/images/" + route
				content := "application/json"
				switch route {
				case "gemini":
					path = "/v1beta/models/gemini-nano-banana-3:generateContent"
					if stream {
						path = "/v1beta/models/gemini-nano-banana-3:streamGenerateContent?alt=sse"
					}
					body.WriteString(`{"contents":[{"role":"user","parts":[{"text":"test"}]}],"response_format":"url"}`)
				case "generations":
					fmt.Fprintf(&body, `{"model":"gemini-nano-banana-3","prompt":"test","response_format":"url","stream":%t}`, stream)
				case "edits":
					form := multipart.NewWriter(&body)
					for k, v := range map[string]string{"model": "gemini-nano-banana-3", "prompt": "edit", "response_format": "url", "stream": fmt.Sprint(stream)} {
						if err := form.WriteField(k, v); err != nil {
							t.Fatal(err)
						}
					}
					file, err := form.CreateFormFile("image", "source.png")
					if err != nil {
						t.Fatal(err)
					}
					if _, err = file.Write(f.png); err != nil {
						t.Fatal(err)
					}
					if err = form.Close(); err != nil {
						t.Fatal(err)
					}
					content = form.FormDataContentType()
				}
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, &body)
				r.Header.Set("Content-Type", content)
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				raw := w.Body.String()
				if w.Code != 200 || !strings.Contains(raw, link) || strings.Contains(raw, "thoughtSignature") || strings.Contains(raw, "PERMISSION_DENIED") || len(f.attempts) != 5 || uploads.Load() != 1 {
					t.Fatalf("status=%d calls=%v uploads=%d response=%.350s", w.Code, f.attempts, uploads.Load(), raw)
				}
			})
		}
	}
}

// 改图请求的参考附件直接交给模拟模型，不创建上游文件。
func (f *subscriptionFixture) UploadInlineMediaToLease(_ context.Context, _ *aistudio.AccountLease, contents []aistudio.Content, _ *aistudio.TemporaryFileCopies, _ bool) ([]aistudio.Content, *aistudio.TemporaryFileCopies, error) {
	return contents, &aistudio.TemporaryFileCopies{}, nil
}
