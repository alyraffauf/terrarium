package palustre

import (
	"fmt"
	"github.com/bluesky-social/indigo/api/bsky"
	"reflect"
	"slices"
	"strings"
)

const postPrefix = "Users who liked or reposted "

func postFacet(description string, offset int) *bsky.RichtextFacet {
	return &bsky.RichtextFacet{Index: &bsky.RichtextFacet_ByteSlice{ByteStart: int64(offset + len(postPrefix)), ByteEnd: int64(offset + len(description))}, Features: []*bsky.RichtextFacet_Features_Elem{{RichtextFacet_Link: &bsky.RichtextFacet_Link{LexiconTypeID: "app.bsky.richtext.facet#link", Uri: strings.TrimPrefix(description, postPrefix)}}}}
}

// Older records stored the canonical post URI on its own line, sometimes
// followed by the original handle-based title. Keep surrounding user text.
func (identity listIdentity) updatePost(list *bsky.GraphList, title, text, description string) (*bsky.GraphList, error) {
	first, _, _ := strings.Cut(text, "\n")
	start := 0
	line := first
	if list.Name != title && text != identity.post {
		return nil, fmt.Errorf("%w: unexpected Cordata list", ErrUnrelatedList)
	}
	legacy := "Liked/reposted " + strings.TrimPrefix(description, postPrefix)
	managed := func(line string) bool { return line == identity.post || line == description || line == legacy }
	if !managed(line) {
		start = strings.LastIndex(text, "\n") + 1
		line = text[start:]
		if !managed(line) {
			return nil, fmt.Errorf("%w: unexpected Cordata post", ErrUnrelatedList)
		}
	}
	end := start + len(line)
	next := text[:start] + description + text[end:]
	if err := validateListDescription(next); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrListUpdate, err)
	}
	link := postFacet(description, start)
	facets := make([]*bsky.RichtextFacet, 0, len(list.DescriptionFacets)+1)
	for _, f := range list.DescriptionFacets {
		if f == nil || f.Index == nil {
			continue
		}
		switch {
		case f.Index.ByteEnd <= int64(start):
			facets = append(facets, f)
		case f.Index.ByteStart >= int64(end):
			delta := int64(len(description) - len(line))
			copyFacet, index := *f, *f.Index
			index.ByteStart += delta
			index.ByteEnd += delta
			copyFacet.Index = &index
			facets = append(facets, &copyFacet)
		}
	}
	pos := 0
	for pos < len(facets) && facets[pos].Index.ByteEnd <= int64(start) {
		pos++
	}
	facets = slices.Insert(facets, pos, link)
	if list.Name == title && next == text && reflect.DeepEqual(facets, list.DescriptionFacets) {
		return nil, nil
	}
	updated := *list
	updated.Name = title
	updated.Description = &next
	updated.DescriptionFacets = facets
	return &updated, nil
}
