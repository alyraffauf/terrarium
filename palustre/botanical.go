package palustre

import (
	"bytes"
	"crypto/sha256"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"

	"golang.org/x/image/vector"
)

type BotanicalIcon uint8

const (
	HeartLeaf BotanicalIcon = iota
	Clover
	Fern
	Sprout
)

// Each silhouette is drawn in a 100-unit square. The list URI fixes the
// palette and tilt for the lifetime of the list.
func (kind BotanicalIcon) render(uri string) ([]byte, error) {
	palettes := [...]uint32{0x303555, 0x183e32, 0x493451, 0x254052, 0x573628, 0x32443c, 0x413458, 0x354521}
	inks := [...]uint32{0xffe8bd, 0xf0df99, 0xf5cee6, 0xbfe9ff, 0xffdfbd, 0xc9f6ce, 0xe9d7ff, 0xedf8ad}
	digest := sha256.Sum256([]byte(uri))
	index := int(digest[2]) % len(palettes)
	paint := func(v uint32) *image.Uniform {
		return image.NewUniform(color.RGBA{uint8(v >> 16), uint8(v >> 8), uint8(v), 255})
	}
	img := image.NewRGBA(image.Rect(0, 0, 256, 256))
	draw.Draw(img, img.Bounds(), paint(palettes[index]), image.Point{}, draw.Src)
	r := vector.NewRasterizer(256, 256)
	tilt := (float64(digest[3])/255 - .5) * .42
	point := func(x, y float64) (float32, float32) {
		x -= 50
		y -= 50
		return float32((50 + x*math.Cos(tilt) - y*math.Sin(tilt)) * 2.56), float32((50 + x*math.Sin(tilt) + y*math.Cos(tilt)) * 2.56)
	}
	move := func(x, y float64) { r.MoveTo(point(x, y)) }
	curve := func(a, b, c, d, e, f float64) {
		x, y := point(a, b)
		u, v := point(c, d)
		w, z := point(e, f)
		r.CubeTo(x, y, u, v, w, z)
	}
	leaf := func(x, y, dx, dy, width float64) {
		move(x, y)
		l := math.Hypot(dx, dy)
		nx, ny := -dy/l*width, dx/l*width
		curve(x+.35*dx+nx, y+.35*dy+ny, x+.8*dx+nx, y+.8*dy+ny, x+dx, y+dy)
		curve(x+.7*dx-nx, y+.7*dy-ny, x+.25*dx-nx, y+.25*dy-ny, x, y)
		r.ClosePath()
	}
	switch kind {
	case HeartLeaf:
		move(49, 83)
		curve(39, 66, 12, 53, 17, 33)
		curve(21, 15, 42, 17, 50, 32)
		curve(62, 12, 85, 17, 84, 38)
		curve(84, 56, 64, 73, 49, 83)
		r.ClosePath()
	case Clover:
		leaf(50, 50, 0, -37, 17)
		leaf(48, 54, -33, -8, 15)
		leaf(52, 54, 33, -8, 15)
		leaf(50, 54, -8, 32, 4)
	case Fern:
		leaf(40, 85, 17, -64, 3)
		for i := 0; i < 3; i++ {
			x, y := 44+float64(i)*4, 70-float64(i)*14
			leaf(x, y, -22+float64(i)*4, -19, 6)
			leaf(x, y, 27-float64(i)*5, -15, 6)
		}
		leaf(55, 31, 5, -17, 5)
	case Sprout:
		leaf(50, 82, 0, -32, 4)
		leaf(50, 55, -32, -27, 11)
		leaf(51, 50, 30, -32, 12)
	}
	r.Draw(img, img.Bounds(), paint(inks[index]), image.Point{})
	var buf bytes.Buffer
	err := png.Encode(&buf, img)
	return buf.Bytes(), err
}
