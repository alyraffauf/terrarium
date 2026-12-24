package terrarium

import "testing"

func TestParsePostLists(t *testing.T) {
	validJSON := `{"reactions":{"list":"at://did:example:owner/app.bsky.graph.list/255rssuvqxgdi","posts":["at://did:example:a/app.bsky.feed.post/1","https://bsky.app/profile/b.example/post/2"]}}`
	got, err := ParsePostLists(validJSON)
	if err != nil {
		t.Fatalf("ParsePostLists valid: %v", err)
	}
	if len(got) != 1 || len(got["reactions"].Posts) != 2 {
		t.Fatalf("unexpected parsed post lists: %+v", got)
	}

	cases := []struct {
		name string
		raw  string
	}{
		{"empty posts", `{"reactions":{"posts":[]}}`},
		{"bad post uri", `{"reactions":{"posts":["not-a-post"]}}`},
		{"bad list uri", `{"reactions":{"list":"not-a-list","posts":["at://did:example:a/app.bsky.feed.post/1"]}}`},
		{"duplicate list uri", `{"a":{"list":"at://did:example:owner/app.bsky.graph.list/same","posts":["at://did:example:a/app.bsky.feed.post/1"]},"b":{"list":"at://did:example:owner/app.bsky.graph.list/same","posts":["at://did:example:a/app.bsky.feed.post/2"]}}`},
		{"untrimmed group id", `{" bad ":{"posts":["at://did:example:a/app.bsky.feed.post/1"]}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePostLists(tc.raw); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
