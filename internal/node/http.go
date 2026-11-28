package node

import (
	"context"
	"net/http"
	"strings"
)

func httpNewRequest(ctx context.Context, method, url string) (*http.Request, error) {
	return http.NewRequestWithContext(ctx, method, url, nil)
}

var _ = strings.TrimSpace
