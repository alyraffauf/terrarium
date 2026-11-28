package palustre

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

type listIdentity struct {
	mentions              map[string]string
	post                  string
	previousNames         []string
	isPreviousDescription func(string) bool
}

// update returns nil for a matching list, an edited copy for a managed list,
// and ErrUnrelatedList when the stored record cannot be adopted.
func (identity listIdentity) update(list *bsky.GraphList, listURI, description string) (*bsky.GraphList, error) {
	if list == nil || list.Purpose == nil || *list.Purpose != moderationListPurpose {
		return nil, fmt.Errorf("%w: expected moderation list at %s", ErrUnrelatedList, listURI)
	}
	title := ListTitle(listURI)
	text := ""
	if list.Description != nil {
		text = *list.Description
	}
	lines := strings.Split(text, "\n")
	last := lines[len(lines)-1]
	legacy := list.Name == description || slices.Contains(identity.previousNames, list.Name)
	if identity.post != "" {
		return identity.updatePost(list, title, text, description)
	}
	if list.Name == title && last == description {
		return identity.facetMentions(list, description), nil
	}
	previousDescription := slices.Contains(identity.previousNames, last)
	if list.Name == title && identity.isPreviousDescription != nil && identity.isPreviousDescription(last) {
		previousDescription = true
	}
	if !legacy && !(list.Name == title && previousDescription && last != "") {
		return nil, fmt.Errorf("%w: refusing to adopt %s", ErrUnrelatedList, listURI)
	}
	updated := *list
	// Keep existing prose and its facets at the same byte offsets.
	if last != description && (last == "" || previousDescription) {
		lastStart := int64(len(text) - len(last))
		updated.DescriptionFacets = slices.DeleteFunc(slices.Clone(list.DescriptionFacets), func(facet *bsky.RichtextFacet) bool {
			return facet == nil || facet.Index == nil || facet.Index.ByteEnd > lastStart
		})
		lines[len(lines)-1] = description
	} else if last != description {
		lines = append(lines, description)
	}
	text = strings.Join(lines, "\n")
	if err := validateListDescription(text); err != nil {
		return nil, fmt.Errorf("%w for %s: %w", ErrListUpdate, listURI, err)
	}
	updated.Name = title
	updated.Description = &text
	if faceted := identity.facetMentions(&updated, description); faceted != nil {
		return faceted, nil
	}
	return &updated, nil
}

var managedHandle = regexp.MustCompile(`@[a-zA-Z0-9.-]+`)

// Only annotate handles supplied by the daemon in its final managed line.
func (identity listIdentity) facetMentions(list *bsky.GraphList, description string) *bsky.GraphList {
	if len(identity.mentions) == 0 || list.Description == nil {
		return nil
	}
	offset := len(*list.Description) - len(description)
	updated := *list
	changed := false
	for _, span := range managedHandle.FindAllStringIndex(description, -1) {
		handle := strings.TrimSuffix(description[span[0]+1:span[1]], ".")
		did := identity.mentions[handle]
		if _, err := syntax.ParseDID(did); err != nil {
			continue
		}
		if _, err := syntax.ParseHandle(handle); err != nil {
			continue
		}
		start := int64(offset + span[0])
		end := start + int64(len(handle)+1)
		correct := false
		for _, f := range updated.DescriptionFacets {
			if f != nil && f.Index != nil && f.Index.ByteStart == start && f.Index.ByteEnd == end {
				for _, feature := range f.Features {
					if feature != nil && feature.RichtextFacet_Mention != nil && feature.RichtextFacet_Mention.Did == did {
						correct = true
					}
				}
			}
		}
		if correct {
			continue
		}
		if !changed {
			updated.DescriptionFacets = slices.Clone(updated.DescriptionFacets)
			changed = true
		}
		updated.DescriptionFacets = slices.DeleteFunc(updated.DescriptionFacets, func(f *bsky.RichtextFacet) bool {
			return f != nil && f.Index != nil && f.Index.ByteStart < end && f.Index.ByteEnd > start
		})
		updated.DescriptionFacets = append(updated.DescriptionFacets, &bsky.RichtextFacet{Index: &bsky.RichtextFacet_ByteSlice{ByteStart: start, ByteEnd: end}, Features: []*bsky.RichtextFacet_Features_Elem{{RichtextFacet_Mention: &bsky.RichtextFacet_Mention{Did: did}}}})
	}
	if !changed {
		return nil
	}
	return &updated
}
