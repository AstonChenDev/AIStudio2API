package app

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
	cos "github.com/tencentyun/cos-go-sdk-v5"
)

const imageURLLifetime = 24 * time.Hour

var (
	cosBucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*-[0-9]+$`)
	cosRegionName = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)+$`)
)

// newCOSImageUploader 只允许由配置的桶名和地域组成 HTTPS 源站地址。
// 上传与预签名共用客户端，凭据不进入 API 配置或管理端响应。
func newCOSImageUploader(cfg config.ImageCOS, transport http.RoundTripper) (api.ImageUploader, error) {
	if cfg == (config.ImageCOS{}) {
		return nil, nil
	}
	if !cosBucketName.MatchString(cfg.Bucket) || len(cfg.Bucket) > 63 || !cosRegionName.MatchString(cfg.Region) || len(cfg.Region) > 63 {
		return nil, errors.New("请检查 IMAGE_COS_BUCKET（包含 APPID）和 IMAGE_COS_REGION")
	}
	if cfg.SecretID == "" || cfg.SecretKey == "" {
		return nil, errors.New("缺少 IMAGE_COS_SECRET_ID 或 IMAGE_COS_SECRET_KEY")
	}
	endpoint := &url.URL{Scheme: "https", Host: cfg.Bucket + ".cos." + cfg.Region + ".myqcloud.com"}
	client := cos.NewClient(&cos.BaseURL{BucketURL: endpoint}, &http.Client{
		Transport: &cos.AuthorizationTransport{
			SecretID: cfg.SecretID, SecretKey: cfg.SecretKey, Transport: transport,
		},
	})
	return func(ctx context.Context, key, mimeType string, body io.Reader, size int64) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		_, err := client.Object.Put(ctx, key, body, &cos.ObjectPutOptions{
			ObjectPutHeaderOptions: &cos.ObjectPutHeaderOptions{
				ContentLength: size,
				ContentType:   mimeType,
				CacheControl:  "private, no-store",
			},
		})
		if err != nil {
			// SDK 的原始错误可能包含请求 URL、签名或服务端返回的鉴权信息。
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return "", errors.New("COS image upload failed")
		}
		link, err := client.Object.GetPresignedURL2(ctx, http.MethodGet, key, imageURLLifetime, nil)
		if err != nil {
			return "", errors.New("COS image URL signing failed")
		}
		return link.String(), nil
	}, nil
}
