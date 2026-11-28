package palustre

import (
	"github.com/bluesky-social/indigo/api/bsky"
	"testing"
)

func TestRepairManagedMentions(t *testing.T) {
	const description = "Accounts clustered around @one.test and @two.test."
	text := "🌿 @one.test\n" + description
	id := listIdentity{mentions: map[string]string{"one.test": "did:example:one", "two.test": "did:example:two"}}
	uri := "at://did:example:owner/app.bsky.graph.list/test"
	purpose := moderationListPurpose
	list := &bsky.GraphList{Name: ListTitle(uri), Description: &text, Purpose: &purpose}
	updated, err := id.update(list, uri, description)
	if err != nil || updated == nil || len(updated.DescriptionFacets) != 2 {
		t.Fatalf("missing facets: %+v, %v", updated, err)
	}
	for _, f := range updated.DescriptionFacets {
		start, end := f.Index.ByteStart, f.Index.ByteEnd
		if start < int64(len("🌿 @one.test\n")) || id.mentions[text[start+1:end]] != f.Features[0].RichtextFacet_Mention.Did {
			t.Fatal(f)
		}
	}
	if again, err := id.update(updated, uri, description); again != nil || err != nil {
		t.Fatal("matching facets should not trigger a write")
	}
}
