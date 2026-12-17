package api

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
)

// ImageUploader 接收生成后的图片字节，返回可下载的签名 URL。错误须适合返回客户端。
type ImageUploader func(ctx context.Context, key, mimeType string, body io.Reader, size int64) (string, error)

var errImageURLUnavailable = errors.New("image URL delivery is not configured")

// containsCOSSignature 同时用于输出正文和客户端回传的参考图，防止临时签名进入账本。
func containsCOSSignature(text string) bool {
	return strings.Contains(text, "q-sign-algorithm=") || strings.Contains(text, "q-signature=") || strings.Contains(text, "q-ak=")
}

// imageResponseFormat 在生成前校验交付方式，避免未配置 COS 时消耗生图配额。
func (s *server) imageResponseFormat(value string) (string, error) {
	format := strings.ToLower(strings.TrimSpace(value))
	switch format {
	case "", "b64_json":
	case "url":
		if s.config.UploadImage == nil {
			return "", errImageURLUnavailable
		}
	default:
		return "", fmt.Errorf("%w: response_format must be url or b64_json", aistudio.ErrInvalidArgument)
	}
	return format, nil
}

// uploadImage 使用随机对象名，避免提示词、用户标识或文件内容摘要出现在链接中。
func (s *server) uploadImage(ctx context.Context, media *aistudio.Blob) (string, error) {
	mimeType, _, _ := strings.Cut(media.MIME, ";")
	mimeType = strings.ToLower(strings.TrimSpace(mimeType))
	ext := mediaExtensions[mimeType]
	if !strings.HasPrefix(mimeType, "image/") || ext == "" {
		return "", errors.New("unsupported image type for URL delivery")
	}
	if media.Empty() {
		return "", errors.New("empty image for URL delivery")
	}
	key := "images/" + time.Now().UTC().Format("2006/01/02") + "/" + rand.Text() + ext
	return s.config.UploadImage(ctx, key, mimeType, media.NewReader(), int64(media.Size()))
}
