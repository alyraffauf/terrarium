package palustre

import (
	"errors"
	"testing"

	"github.com/bluesky-social/indigo/api/bsky"
)

func TestPostGroupListAdoptionAndRejection(t *testing.T) {
	uri := "at://did:example:owner/app.bsky.graph.list/255rssuvqxgdi"
	title := ListTitle(uri)
	purpose := moderationListPurpose
	id := listIdentity{isPreviousDescription: isPostListDescription}

	t.Run("adopts single-post cordata list and clears stale link facet", func(t *testing.T) {
		single := "Users who liked or reposted https://bsky.app/profile/did:plc:gm2gj4v7isgrlsww3ya7hpy2/post/3n2mn47tqtk2e"
		existing := &bsky.GraphList{
			Name:              title,
			Description:       &single,
			DescriptionFacets: []*bsky.RichtextFacet{postFacet(single, 0)},
			Purpose:           &purpose,
		}
		updated, err := id.update(existing, uri, postGroupDescription)
		if err != nil {
			t.Fatalf("unexpected error adopting single-post list: %v", err)
		}
		if updated == nil || updated.Description == nil || *updated.Description != postGroupDescription {
			t.Fatalf("updated description = %+v, want %q", updated, postGroupDescription)
		}
		if len(updated.DescriptionFacets) != 0 {
			t.Fatalf("expected stale link facet cleared, got %+v", updated.DescriptionFacets)
		}
		if again, err := id.update(updated, uri, postGroupDescription); err != nil || again != nil {
			t.Fatalf("second update should be a no-op: updated=%+v err=%v", again, err)
		}
	})

	t.Run("preserves manual note above single-post cordata line", func(t *testing.T) {
		note := "manual note\n"
		single := "Users who liked or reposted https://bsky.app/profile/did:plc:gm2gj4v7isgrlsww3ya7hpy2/post/3n2mn47tqtk2e"
		text := note + single
		existing := &bsky.GraphList{
			Name:              title,
			Description:       &text,
			DescriptionFacets: []*bsky.RichtextFacet{postFacet(single, len(note))},
			Purpose:           &purpose,
		}
		updated, err := id.update(existing, uri, postGroupDescription)
		if err != nil || updated == nil || updated.Description == nil {
			t.Fatalf("expected updated list, got updated=%+v err=%v", updated, err)
		}
		want := note + postGroupDescription
		if *updated.Description != want {
			t.Fatalf("description = %q, want %q", *updated.Description, want)
		}
	})

	t.Run("rejects unrelated manual list", func(t *testing.T) {
		manual := "my friends list"
		existing := &bsky.GraphList{
			Name:        title,
			Description: &manual,
			Purpose:     &purpose,
		}
		_, err := id.update(existing, uri, postGroupDescription)
		if !errors.Is(err, ErrUnrelatedList) {
			t.Fatalf("expected ErrUnrelatedList, got %v", err)
		}
	})
}
