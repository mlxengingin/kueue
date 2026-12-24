package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type PromClient struct {
	BaseURL string
	Query   string
	HTTP    *http.Client
}

func NewPromClient(base, query string, timeout time.Duration) *PromClient {
	return &PromClient{BaseURL: strings.TrimRight(base, "/"), Query: query, HTTP: &http.Client{Timeout: timeout}}
}

type promResponse struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string  `json:"metric"`
			Value  [2]json.RawMessage `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

func (p *PromClient) QueryGPUMemory(ctx context.Context) ([]GPUSample, error) {
	u := p.BaseURL + "/api/v1/query?query=" + url.QueryEscape(p.Query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus HTTP %d", resp.StatusCode)
	}
	var pr promResponse
	if err := json.Unmarshal(body, &pr); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}
	if pr.Status != "success" {
		return nil, fmt.Errorf("prometheus status %q: %s", pr.Status, pr.Error)
	}
	out := make([]GPUSample, 0, len(pr.Data.Result))
	for _, r := range pr.Data.Result {
		node := r.Metric["node"]
		if node == "" {
			node = r.Metric["Hostname"]
		}
		if node == "" {
			node = r.Metric["kubernetes_node"]
		}
		var ts float64
		_ = json.Unmarshal(r.Value[0], &ts)
		var vs string
		if err := json.Unmarshal(r.Value[1], &vs); err != nil {
			continue
		}
		v, err := strconv.ParseFloat(vs, 64)
		if err != nil {
			continue
		}
		// Only a real device UUID may be handed to HAMi; the "gpu" label is the index and is
		// kept separately for ordering and messages.
		uuid := r.Metric["UUID"]
		out = append(out, GPUSample{Node: node, UUID: uuid, Index: r.Metric["gpu"], UsedMB: v, Time: time.Unix(int64(ts), 0)})
	}
	return out, nil
}
