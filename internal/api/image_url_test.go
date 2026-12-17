package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
)

// imageFixture 只替换上游模型和文件服务，经过实际 HTTP 路由、事件收集和响应编码。
type imageFixture struct {
	aistudio.Service
	aistudio.FileService
	calls atomic.Int32
	png   []byte
}

func (f *imageFixture) Models(context.Context) ([]aistudio.Model, error) {
	return []aistudio.Model{{ID: "test-image", Methods: []string{"generateContent"}, Capabilities: map[string]bool{"image_route": true}}}, nil
}

func (f *imageFixture) Generate(context.Context, aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
	f.calls.Add(1)
	events := make(chan aistudio.Event, 3)
	events <- aistudio.Event{Kind: aistudio.EventText, Part: aistudio.Part{Text: "caption"}}
	events <- aistudio.Event{Kind: aistudio.EventMedia, Part: aistudio.Part{
		InlineData: &aistudio.Blob{MIME: "image/png", Data: f.png}, ThoughtSignature: "test-signature",
	}}
	events <- aistudio.Event{Kind: aistudio.EventFinish, FinishReason: "stop", Usage: &aistudio.Usage{OutputTokens: 42, TotalTokens: 42}}
	close(events)
	return events, nil
}

func (f *imageFixture) UploadFile(context.Context, aistudio.UploadRequest) (aistudio.FileRef, error) {
	return aistudio.FileRef{ID: "file-id"}, nil
}

func (f *imageFixture) FileMetadata(context.Context, string) (aistudio.FileMetadata, error) {
	return aistudio.FileMetadata{ID: "file-id", Alias: "example", MIME: "image/png"}, nil
}

func newImageFixture(t *testing.T) *imageFixture {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewNRGBA(image.Rect(0, 0, 16, 16))); err != nil {
		t.Fatal(err)
	}
	return &imageFixture{png: b.Bytes()}
}

type imageLedger struct {
	RequestLedger
	body RequestBody
}

func (*imageLedger) BodyCapture() bool        { return true }
func (l *imageLedger) SaveBody(b RequestBody) { l.body = b }

const signedImage = "https://bucket.example/images/example.png?q-sign-algorithm=sha1&q-signature=fixture"

func (f *imageFixture) request(t *testing.T, route, format string, stream bool) *http.Request {
	t.Helper()
	var body bytes.Buffer
	path := "/v1/images/" + route
	contentType := "application/json"
	if route == "edits" {
		form := multipart.NewWriter(&body)
		for key, value := range map[string]string{"model": "test-image", "prompt": "edit", "stream": fmt.Sprint(stream), "response_format": format} {
			if value != "" {
				if err := form.WriteField(key, value); err != nil {
					t.Fatal(err)
				}
			}
		}
		file, err := form.CreateFormFile("image", "reference.png")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = file.Write(f.png); err != nil {
			t.Fatal(err)
		}
		if err = form.Close(); err != nil {
			t.Fatal(err)
		}
		contentType = form.FormDataContentType()
	} else {
		values := map[string]any{"model": "test-image", "prompt": "draw", "stream": stream}
		if route == "gemini" {
			path = "/v1beta/models/test-image:generateContent"
			if stream {
				path = "/v1beta/models/test-image:streamGenerateContent?alt=sse"
			}
			values = map[string]any{"contents": []any{map[string]any{"parts": []any{map[string]string{"text": "draw"}}}}}
		}
		if format != "" {
			values["response_format"] = format
		}
		if err := json.NewEncoder(&body).Encode(values); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, path, &body)
	req.Header.Set("Content-Type", contentType)
	return req
}

func imageTestHandler(f *imageFixture, upload ImageUploader, ledger RequestLedger) http.Handler {
	return NewHandler(f, Config{APIKeys: func() string { return "" }, UploadImage: upload, Ledger: ledger})
}

// TestImageURLResponses 同时覆盖 URL、默认及显式 Base64，验证流式和非流式的字段与上传次数。
func TestImageURLResponses(t *testing.T) {
	for _, route := range []string{"gemini", "generations", "edits"} {
		for _, stream := range []bool{false, true} {
			for _, format := range []string{"url", "", "b64_json"} {
				t.Run(fmt.Sprintf("%s/stream=%t/format=%s", route, stream, format), func(t *testing.T) {
					f := newImageFixture(t)
					var uploads atomic.Int32
					upload := func(ctx context.Context, key, mime string, body io.Reader, size int64) (string, error) {
						uploads.Add(1)
						data, err := io.ReadAll(body)
						if err != nil || int64(len(data)) != size {
							t.Error("wrong upload length")
						}
						if !regexp.MustCompile(`^images/\d{4}/\d{2}/\d{2}/[A-Za-z0-9_-]+\.png$`).MatchString(key) || mime != "image/png" || !bytes.Equal(data, f.png) {
							t.Error("unexpected object path, MIME or bytes")
						}
						return signedImage, nil
					}
					ledger := &imageLedger{}
					w := httptest.NewRecorder()
					imageTestHandler(f, upload, ledger).ServeHTTP(w, f.request(t, route, format, stream))
					raw := w.Body.String()
					if w.Code != 200 || f.calls.Load() != 1 {
						t.Fatalf("HTTP %d: %s", w.Code, raw)
					}
					if stream != strings.Contains(w.Header().Get("Content-Type"), "event-stream") {
						t.Fatal("incorrect response type")
					}
					var frames []map[string]any
					for line := range strings.SplitSeq(raw, "\n") {
						if stream && !strings.HasPrefix(line, "data:") {
							continue
						}
						if strings.TrimSpace(line) == "" {
							continue
						}
						var frame map[string]any
						if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data:")), &frame); err != nil {
							t.Fatal(err)
						}
						frames = append(frames, frame)
					}
					if len(frames) == 0 {
						t.Fatal("empty response")
					}
					var link, encoded string
					if route == "gemini" {
						var parts []any
						for _, frame := range frames {
							candidate := frame["candidates"].([]any)[0].(map[string]any)
							parts = append(parts, candidate["content"].(map[string]any)["parts"].([]any)...)
						}
						if len(parts) != 2 || parts[0].(map[string]any)["text"] != "caption" || !strings.Contains(raw, `"finishReason":"STOP"`) || frames[len(frames)-1]["usageMetadata"] == nil {
							t.Fatalf("Gemini metadata: %s", raw)
						}
						part := parts[1].(map[string]any)
						if format == "url" {
							if strings.Contains(raw, `"thoughtSignature"`) {
								t.Fatal("URL response contains a thought signature")
							}
							file := part["fileData"].(map[string]any)
							if file["mimeType"] != "image/png" {
								t.Fatal("wrong MIME")
							}
							link = file["fileUri"].(string)
						} else {
							if part["thoughtSignature"] != "test-signature" {
								t.Fatal("inline response lost its thought signature")
							}
							encoded = part["inlineData"].(map[string]any)["data"].(string)
						}
					} else {
						item := frames[0]
						if stream {
							event := "image_generation.completed"
							if route == "edits" {
								event = "image_edit.completed"
							}
							if item["type"] != event || item["usage"] == nil || item["size"] != "16x16" {
								t.Fatalf("stream metadata: %s", raw)
							}
						} else {
							item = item["data"].([]any)[0].(map[string]any)
						}
						if item["revised_prompt"] != "caption" {
							t.Fatal("missing revised_prompt")
						}
						link, _ = item["url"].(string)
						encoded, _ = item["b64_json"].(string)
					}
					if format == "url" {
						if uploads.Load() != 1 || link != signedImage || strings.Contains(raw, "b64_json") || strings.Contains(raw, "inlineData") || strings.Contains(raw, ";base64,") {
							t.Fatal("expected only a signed image URL")
						}
						if strings.Contains(ledger.body.Response, "q-sign") || ledger.body.ResponseSize != int64(len(raw)) {
							t.Fatal("signed URL captured or incorrect response size")
						}
					} else if uploads.Load() != 0 || link != "" || encoded != base64.StdEncoding.EncodeToString(f.png) {
						t.Fatal("inline image changed")
					}
				})
			}
		}
	}
}

func TestImageURLFailures(t *testing.T) {
	for _, route := range []string{"gemini", "generations", "edits"} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", route, stream), func(t *testing.T) {
				f := newImageFixture(t)
				for _, tc := range []struct {
					format string
					status int
				}{{"url", 503}, {"invalid", 400}} {
					w := httptest.NewRecorder()
					imageTestHandler(f, nil, nil).ServeHTTP(w, f.request(t, route, tc.format, stream))
					if w.Code != tc.status || f.calls.Load() != 0 {
						t.Fatalf("preflight HTTP %d, calls=%d", w.Code, f.calls.Load())
					}
				}
				upload := func(context.Context, string, string, io.Reader, int64) (string, error) {
					return "", errors.New("COS image upload failed")
				}
				w := httptest.NewRecorder()
				imageTestHandler(f, upload, nil).ServeHTTP(w, f.request(t, route, "url", stream))
				raw := w.Body.String()
				if !strings.Contains(raw, "COS image upload failed") || !strings.Contains(raw, `"error"`) || strings.Contains(raw, "b64_json") || strings.Contains(raw, "inlineData") || strings.Contains(raw, ".completed") {
					t.Fatalf("unexpected error response: %s", raw)
				}
				if !(route == "gemini" && stream) && w.Code != 502 {
					t.Fatalf("HTTP %d", w.Code)
				}
			})
		}
	}
}

// TestGeminiImageDeliveryPrecedence 验证顶层开关和原生 Files API 的优先级，流式 JSON 数组也应支持 COS。
func TestGeminiImageDeliveryPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name, format, want string
	}{
		{"native", "", geminiFilesURIPrefix + "example"},
		{"inline", `"response_format":"b64_json",`, `"inlineData"`},
		{"cos", `"responseFormat":"url",`, "https://bucket.example/images/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newImageFixture(t)
			req := httptest.NewRequest("POST", "/v1/models/test-image:streamGenerateContent", strings.NewReader(`{`+tc.format+`
				"contents":[{"parts":[{"text":"draw"}]}],
				"generationConfig":{"responseFormat":{"image":{"delivery":"URI","mimeType":"IMAGE_JPEG"}}}
			}`))
			var uploads atomic.Int32
			upload := func(_ context.Context, key, mime string, r io.Reader, _ int64) (string, error) {
				uploads.Add(1)
				if _, err := jpeg.Decode(r); err != nil || mime != "image/jpeg" || !strings.HasSuffix(key, ".jpg") {
					t.Error("image must be converted before upload")
				}
				return signedImage, nil
			}
			w := httptest.NewRecorder()
			imageTestHandler(f, upload, nil).ServeHTTP(w, req)
			if strings.Contains(w.Body.String(), `"thoughtSignature"`) != (tc.name != "cos") {
				t.Fatalf("unexpected %s signature handling", tc.name)
			}
			if w.Code != 200 || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), tc.want) || (uploads.Load() == 1) != (tc.name == "cos") {
				t.Fatalf("unexpected %s delivery: %s", tc.name, w.Body.String())
			}
		})
	}
}

// signedImageFixture 覆盖图片前后的独立签名、带签名的文本、思考草图和终帧图片。
type signedImageFixture struct {
	*imageFixture
	signature string
}

func (f signedImageFixture) Generate(context.Context, aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
	events := make(chan aistudio.Event, 6)
	sig := aistudio.Event{Kind: aistudio.EventThoughtSignature, Part: aistudio.Part{ThoughtSignature: f.signature}}
	events <- sig
	events <- aistudio.Event{Kind: aistudio.EventText, Part: aistudio.Part{Text: "caption", ThoughtSignature: f.signature}}
	events <- aistudio.Event{Kind: aistudio.EventReasoning, Part: aistudio.Part{
		Thought: true, InlineData: aistudio.NewBlob("image/png", f.png), ThoughtSignature: f.signature,
	}}
	events <- aistudio.Event{Kind: aistudio.EventMedia, FinishFrame: true, Part: aistudio.Part{
		InlineData: aistudio.NewBlob("image/png", f.png), ThoughtSignature: f.signature,
	}}
	events <- sig
	events <- aistudio.Event{Kind: aistudio.EventFinish, FinishReason: "stop", Usage: &aistudio.Usage{OutputTokens: 42, TotalTokens: 42}}
	close(events)
	return events, nil
}

func TestGeminiImageURLSignatureFrames(t *testing.T) {
	f := signedImageFixture{newImageFixture(t), strings.Repeat("A", 1<<20)}
	for _, method := range []string{"generateContent", "streamGenerateContent", "streamGenerateContent?alt=sse"} {
		t.Run(method, func(t *testing.T) {
			var uploads atomic.Int32
			handler := NewHandler(f, Config{
				APIKeys: func() string { return "" },
				UploadImage: func(context.Context, string, string, io.Reader, int64) (string, error) {
					uploads.Add(1)
					return signedImage, nil
				},
			})
			req := httptest.NewRequest("POST", "/v1beta/models/test-image:"+method, strings.NewReader(
				`{"contents":[{"parts":[{"text":"draw"}]}],"response_format":"url","generationConfig":{"thinkingConfig":{"includeThoughts":true}}}`))
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != 200 || w.Body.Len() >= 4096 || uploads.Load() != 1 {
				t.Fatalf("HTTP %d, response bytes=%d, uploads=%d", w.Code, w.Body.Len(), uploads.Load())
			}
			raw := w.Body.String()
			for _, unwanted := range []string{`"thoughtSignature"`, `"inlineData"`, `"text":""`} {
				if strings.Contains(raw, unwanted) {
					t.Fatalf("unexpected %s in URL response", unwanted)
				}
			}
			for _, want := range []string{`"text":"caption"`, `"fileUri"`, `"finishReason":"STOP"`, `"totalTokenCount":42`} {
				if strings.Count(raw, want) != 1 {
					t.Fatalf("expected one %s in URL response", want)
				}
			}
		})
	}
}

func TestGeminiURLFunctionCallSignature(t *testing.T) {
	call := &aistudio.FunctionCall{ID: "call", Name: "lookup", ThoughtSignature: "call-signature"}
	event := aistudio.Event{Kind: aistudio.EventToolCall, Part: aistudio.Part{
		ThoughtSignature: "part-signature", FunctionCall: call,
	}}
	got, err := (&server{}).deliverMedia(t.Context(), geminiDelivery{imageURL: true}, event)
	if err != nil || got.FunctionCall == nil || got.FunctionCall.ID != call.ID {
		t.Fatal("missing function call")
	}
	if _, ok := geminiOutputPart(got.Part)["thoughtSignature"]; ok {
		t.Fatal("function call signature resurfaced in URL mode")
	}
	if event.ThoughtSignature != "part-signature" || call.ThoughtSignature != "call-signature" {
		t.Fatal("original event changed")
	}
}

func TestOpenAIMultipleImageURLs(t *testing.T) {
	f := newImageFixture(t)
	keys := make(map[string]bool)
	upload := func(_ context.Context, key, mime string, r io.Reader, _ int64) (string, error) {
		keys[key] = true
		img, err := jpeg.DecodeConfig(r)
		if err != nil || mime != "image/jpeg" || img.Width != 8 || img.Height != 8 {
			t.Error("expected resized JPEG")
		}
		return "https://bucket.example/" + key, nil
	}
	req := httptest.NewRequest("POST", "/v1/images/generations", strings.NewReader(`{"prompt":"draw","model":"test-image","n":2,"size":"8x8","output_format":"jpeg","response_format":"url"}`))
	w := httptest.NewRecorder()
	imageTestHandler(f, upload, nil).ServeHTTP(w, req)
	if w.Code != 200 || len(keys) != 2 || strings.Count(w.Body.String(), `"url"`) != 2 {
		t.Fatalf("expected two independent URLs: %s", w.Body.String())
	}
}

func TestGeminiImageURLSkipsDrafts(t *testing.T) {
	s := &server{config: Config{UploadImage: func(context.Context, string, string, io.Reader, int64) (string, error) {
		t.Fatal("unexpected draft upload")
		return "", nil
	}}}
	draft := aistudio.Event{Kind: aistudio.EventReasoning, Part: aistudio.Part{Thought: true, ThoughtSignature: "draft-signature", InlineData: aistudio.NewBlob("image/png", []byte("draft"))}}
	got, err := s.deliverMedia(t.Context(), geminiDelivery{imageURL: true}, draft)
	if err != nil || got.HasContent() {
		t.Fatal("unexpected thought image delivery")
	}
	external := aistudio.Event{Kind: aistudio.EventMedia, Part: aistudio.Part{ExternalMedia: &aistudio.ExternalMedia{MIME: "image/png", URL: "https://upstream.example/image"}}}
	if _, err := s.deliverMedia(t.Context(), geminiDelivery{imageURL: true}, external); err == nil {
		t.Fatal("upstream file URL cannot substitute for a COS object")
	}
}

func TestImageURLReferencePrivacy(t *testing.T) {
	// 无效地址在构造请求时即失败，不触发网络调用。
	ref := "https://invalid.%zz/images/test.png?q-signature=private-test-value"
	contents := []aistudio.Content{{Role: aistudio.RoleUser, Parts: []aistudio.Part{{File: &aistudio.FileRef{ID: ref}}}}}
	err := inlineRemoteMedia(t.Context(), contents)
	if err == nil || strings.Contains(err.Error(), "private-test-value") {
		t.Fatal("signed image reference leaked in error")
	}
	var capture bodyCapture
	capture.add([]byte(ref))
	if text, size := capture.result(); strings.Contains(text, "private-test-value") || size != int64(len(ref)) {
		t.Fatal("signed image reference leaked in ledger")
	}
}
