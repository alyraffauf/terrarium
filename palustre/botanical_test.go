package palustre

import (
	"bytes"
	"image/png"
	"testing"
)

func TestBotanicalIcons(t *testing.T) {
	seen := map[string]bool{}
	for _, kind := range []BotanicalIcon{HeartLeaf, Clover, Fern, Sprout} {
		first, err := kind.render("at://example/list/one")
		if err != nil {
			t.Fatal(err)
		}
		again, err := kind.render("at://example/list/one")
		if err != nil || !bytes.Equal(first, again) || seen[string(first)] {
			t.Fatal("unstable or duplicated silhouette", kind)
		}
		seen[string(first)] = true
		im, err := png.Decode(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		bg := im.At(0, 0)
		ink := 0
		for y := 0; y < 24; y++ {
			for x := 0; x < 24; x++ {
				if im.At(x*256/24, y*256/24) != bg {
					ink++
				}
			}
		}
		if ink < 55 || ink > 330 {
			t.Fatalf("icon %d covers %d of 576 thumbnail pixels", kind, ink)
		}
	}
}
