// Package thanos 提供轻量级 Thanos/Prometheus Query API 客户端。
package thanos

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	Endpoint string
	Timeout  time.Duration
	client   *http.Client
}

func NewClient(endpoint string, timeout time.Duration) *Client {
	return &Client{
		Endpoint: strings.TrimRight(endpoint, "/"),
		Timeout:  timeout,
		client:   &http.Client{Timeout: timeout},
	}
}

type QueryResult struct {
	Status    string     `json:"status"`
	Data      *QueryData `json:"data,omitempty"`
	Error     string     `json:"error,omitempty"`
	ErrorType string     `json:"errorType,omitempty"`
}

type QueryData struct {
	ResultType string      `json:"resultType"`
	Result     interface{} `json:"result"`
}

func (c *Client) Query(ctx context.Context, query string) (*QueryResult, error) {
	if c.Endpoint == "" {
		return nil, fmt.Errorf("Thanos endpoint 未配置")
	}
	u := fmt.Sprintf("%s/api/v1/query?query=%s", c.Endpoint, url.QueryEscape(query))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("创建请求失败: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求 Thanos 失败: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("读取响应失败: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		preview := string(body)
		if len(preview) > 500 {
			preview = preview[:500]
		}
		return nil, fmt.Errorf("Thanos HTTP %d: %s", resp.StatusCode, preview)
	}
	var result QueryResult
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %w", err)
	}
	return &result, nil
}
