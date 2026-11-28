package main

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// Share the resolver budget across dashboard clients. A partial response leaves
// the original DID available as the label for slow or unavailable identities.
func (api *analyticsAPI) targetLabels() http.HandlerFunc {
	slots := make(chan struct{}, 4)
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
		defer cancel()
		labels := map[string]string{}
		var mu sync.Mutex
		var wg sync.WaitGroup
	lookup:
		for did := range api.service.targets {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				break lookup
			}
			wg.Go(func() {
				defer func() { <-slots }()
				doc, _, err := api.service.api.CachedDID(ctx, did)
				if err == nil && doc.Handle != "" && ctx.Err() == nil {
					mu.Lock()
					labels[did] = doc.Handle
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		writeAnalyticsJSON(w, map[string]any{"labels": labels})
	}
}
