package requestdb

import (
	"cmp"
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
)

// SubscriptionHistory 仅读取最近一个排除周期的调度证据。attempts 记录中途失败的
// 账户，顶层 account 记录最终账户，故即使请求成功也需要检查失败尝试。
func (store *Store) SubscriptionHistory(ctx context.Context, now time.Time) ([]aistudio.SubscriptionHistory, error) {
	rows, err := store.db.QueryContext(ctx, `SELECT time,model,account,status,state,error,attempts,path
FROM requests
WHERE time > ? AND time <= ? AND model != ''
AND ((status=200 AND state='completed' AND account!='') OR length(attempts)>2 OR error LIKE '%PERMISSION_DENIED%' OR error LIKE '%HTTP 403%')`,
		now.Add(-aistudio.SubscriptionDenialTTL).UnixMilli(), now.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	index := map[[2]string]int{}
	var items []aistudio.SubscriptionHistory
	record := func(account, model string, at time.Time, success bool) {
		account = strings.ToLower(strings.TrimSpace(account))
		if account == "" {
			return
		}
		key := [2]string{account, model}
		i, ok := index[key]
		if !ok {
			i = len(items)
			index[key] = i
			items = append(items, aistudio.SubscriptionHistory{Account: account, Model: model})
		}
		v := &items[i]
		if success {
			if v.SucceededAt.Before(at) {
				v.SucceededAt = at
			}
		} else if v.DeniedAt.Before(at) {
			v.DeniedAt = at
		}
	}
	for rows.Next() {
		var millis int64
		var model, account, state, reason, attempts, path string
		var status int
		if err := rows.Scan(&millis, &model, &account, &status, &state, &reason, &attempts, &path); err != nil {
			return nil, err
		}
		if isCountTokensPath(path) {
			continue
		}
		at := time.UnixMilli(millis).UTC()
		if status == 200 && state == "completed" {
			record(account, model, at, true)
		} else if aistudio.RecordedSubscriptionDenial(reason) {
			record(account, model, at, false)
		}
		if len(attempts) <= 2 {
			continue
		}
		var failed []api.RequestAttempt
		if err := json.Unmarshal([]byte(attempts), &failed); err != nil {
			continue
		}
		for _, attempt := range failed {
			if !attempt.Superseded && aistudio.RecordedSubscriptionDenial(attempt.Error) {
				// 模型组和故障转移可能在同一请求中切换模型，旧记录缺少成员字段时沿用请求模型。
				record(attempt.Account, cmp.Or(strings.TrimSpace(attempt.Model), model), at, false)
			}
		}
	}
	return items, rows.Err()
}
