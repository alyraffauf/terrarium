package capensis

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"time"
)

const defaultAuditInterval = 7 * 24 * time.Hour

type rosterEntry struct {
	Active   bool
	Status   string
	AuditDue int64
}

type rosterChange struct {
	DID      string
	Active   bool
	Status   string
	AuditDue int64
}

type rosterDiff struct {
	Upserts    []rosterChange
	Removals   []string
	Departures []string
}

func (diff rosterDiff) empty() bool {
	return len(diff.Upserts) == 0 && len(diff.Removals) == 0 && len(diff.Departures) == 0
}

func needsRosterCheck(previous map[string]rosterEntry, did string, active bool, status string, nowUnix int64) bool {
	prev, exists := previous[did]
	if !exists {
		return true
	}
	return prev.Active != active || prev.Status != status || prev.AuditDue <= nowUnix
}

// nextAuditDue spreads periodic verification audits deterministically over
// [interval/2, interval] so unchanged accounts do not bunch onto one scan.
func nextAuditDue(pds, did string, now time.Time, interval time.Duration) int64 {
	if interval <= 0 {
		interval = defaultAuditInterval
	}
	seconds := max(int64(1), int64(interval/time.Second))
	base := seconds / 2
	spread := seconds - base
	if spread <= 1 {
		return now.Unix() + seconds
	}
	sum := sha256.Sum256([]byte(pds + "\n" + did))
	offset := int64(binary.BigEndian.Uint64(sum[:8]) % uint64(spread))
	return now.Unix() + base + offset
}

func diffRoster(pds string, previous, scanned map[string]rosterEntry, members []string, now time.Time, auditInterval time.Duration) rosterDiff {
	nowUnix := now.Unix()
	var diff rosterDiff
	for did, current := range scanned {
		if !needsRosterCheck(previous, did, current.Active, current.Status, nowUnix) {
			continue
		}
		diff.Upserts = append(diff.Upserts, rosterChange{
			DID:      did,
			Active:   current.Active,
			Status:   current.Status,
			AuditDue: nextAuditDue(pds, did, now, auditInterval),
		})
	}
	departed := make(map[string]bool)
	for did := range previous {
		if _, present := scanned[did]; !present {
			diff.Removals = append(diff.Removals, did)
			departed[did] = true
		}
	}
	for _, did := range members {
		if _, present := scanned[did]; !present {
			departed[did] = true
		}
	}
	for did := range departed {
		diff.Departures = append(diff.Departures, did)
	}
	slices.SortFunc(diff.Upserts, func(a, b rosterChange) int {
		if a.DID < b.DID {
			return -1
		}
		if a.DID > b.DID {
			return 1
		}
		return 0
	})
	slices.Sort(diff.Removals)
	slices.Sort(diff.Departures)
	return diff
}
