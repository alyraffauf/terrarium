package capensis

import (
	"context"

	"github.com/alyraffauf/terrarium/palustre"
)

func (db *store) targetEvents(targets []*listTarget) func(context.Context, palustre.Event) (bool, error) {
	return func(ctx context.Context, event palustre.Event) (bool, error) {
		switch event.Kind {
		case "identity", "account", "sync":
		case "commit":
			if !event.MalformedFollow {
				return false, nil
			}
		default:
			return false, nil
		}
		did := event.Payload.Did
		for _, t := range targets {
			if seen := t.inventory.Load(); seen != nil && (*seen)[did] {
				return true, nil
			}
		}
		return db.queries.IsLocalAccount(ctx, did)
	}
}
