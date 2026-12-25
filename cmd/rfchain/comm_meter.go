package main

import (
	"blockEmulator/rfchain"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

type byteMetrics struct {
	BytesIn  uint64 `json:"bytes_in"`
	BytesOut uint64 `json:"bytes_out"`
}

type countingResponseWriter struct {
	http.ResponseWriter
	written atomic.Uint64
}

func (w *countingResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		w.written.Add(uint64(n))
	}
	return n, err
}

// withByteMetrics wraps a node or broker HTTP handler to count real request and
// response bytes across consensus/relay traffic and exposes GET /metrics.
func withByteMetrics(next http.Handler) http.Handler {
	var inBytes, outBytes atomic.Uint64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(byteMetrics{
				BytesIn:  inBytes.Load(),
				BytesOut: outBytes.Load(),
			})
			return
		}
		if r.ContentLength > 0 {
			inBytes.Add(uint64(r.ContentLength))
		}
		cw := &countingResponseWriter{ResponseWriter: w}
		next.ServeHTTP(cw, r)
		outBytes.Add(cw.written.Load())
	})
}

func fetchEndpointMetrics(ctx context.Context, client *http.Client, baseURL string) (byteMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/metrics", nil)
	if err != nil {
		return byteMetrics{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return byteMetrics{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return byteMetrics{}, nil
	}
	var m byteMetrics
	if err = json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return byteMetrics{}, err
	}
	return m, nil
}

func collectClusterBytes(ctx context.Context, client *http.Client, cfg rfchain.Config) (totalIn, totalOut uint64) {
	urls := []string{}
	for _, c := range cfg.Committees {
		for _, m := range c.Members {
			if m.URL != "" {
				urls = append(urls, m.URL)
			}
		}
	}
	for _, u := range cfg.BrokerURLs {
		if u != "" {
			urls = append(urls, u)
		}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, u := range urls {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			m, err := fetchEndpointMetrics(ctx, client, url)
			if err != nil {
				return
			}
			mu.Lock()
			totalIn += m.BytesIn
			totalOut += m.BytesOut
			mu.Unlock()
		}(u)
	}
	wg.Wait()
	return totalIn, totalOut
}

func measureStorageBytes(runDir string) (total uint64, count int) {
	entries, err := os.ReadDir(filepath.Join(runDir, "data"))
	if err != nil {
		return 0, 0
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".db") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		total += uint64(info.Size())
		count++
	}
	return total, count
}
