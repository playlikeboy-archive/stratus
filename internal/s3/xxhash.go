package s3

import (
	"encoding/binary"
	"hash"
	"math/bits"
)

// XXH64, XXH3-64 and XXH3-128, written from the xxHash specification
// (https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md, v0.2.0)
// and checked against its sanity test vectors (xxhash_test.go). S3 uses the
// default seed (0) and the default secret, and transmits each value in the
// canonical big-endian byte order, base64-encoded; XXH3-128 as its high 64
// bits followed by its low 64 bits.

const (
	xxPrime32_1 = 0x9E3779B1
	xxPrime32_2 = 0x85EBCA77
	xxPrime32_3 = 0xC2B2AE3D
	xxPrime64_1 = 0x9E3779B185EBCA87
	xxPrime64_2 = 0xC2B2AE3D27D4EB4F
	xxPrime64_3 = 0x165667B19E3779F9
	xxPrime64_4 = 0x85EBCA77C2B2AE63
	xxPrime64_5 = 0x27D4EB2F165667C5
	xxPrimeMX1  = 0x165667919E3779F9
	xxPrimeMX2  = 0x9FB21C651E98DF25
)

var xxh3DefaultSecret = [192]byte{
	0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
	0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
	0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
	0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
	0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
	0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
	0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
	0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
	0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
	0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
	0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
	0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
}

func le64(b []byte) uint64 { return binary.LittleEndian.Uint64(b) }
func le32(b []byte) uint32 { return binary.LittleEndian.Uint32(b) }

// mul128 returns the high and low halves of the 128-bit product a*b.
func mul128(a, b uint64) (hi, lo uint64) { return bits.Mul64(a, b) }

func mulFold64(a, b uint64) uint64 {
	hi, lo := mul128(a, b)
	return hi ^ lo
}

// ---- XXH64 ----

func xxh64Round(acc, lane uint64) uint64 {
	acc += lane * xxPrime64_2
	acc = bits.RotateLeft64(acc, 31)
	return acc * xxPrime64_1
}

func xxh64Merge(acc, v uint64) uint64 {
	acc ^= xxh64Round(0, v)
	return acc*xxPrime64_1 + xxPrime64_4
}

func xxh64Avalanche(h uint64) uint64 {
	h ^= h >> 33
	h *= xxPrime64_2
	h ^= h >> 29
	h *= xxPrime64_3
	h ^= h >> 32
	return h
}

func xxh64(in []byte, seed uint64) uint64 {
	n := len(in)
	var acc uint64
	if n >= 32 {
		v1 := seed + xxPrime64_1 + xxPrime64_2
		v2 := seed + xxPrime64_2
		v3 := seed
		v4 := seed - xxPrime64_1
		for len(in) >= 32 {
			v1 = xxh64Round(v1, le64(in[0:]))
			v2 = xxh64Round(v2, le64(in[8:]))
			v3 = xxh64Round(v3, le64(in[16:]))
			v4 = xxh64Round(v4, le64(in[24:]))
			in = in[32:]
		}
		acc = bits.RotateLeft64(v1, 1) + bits.RotateLeft64(v2, 7) + bits.RotateLeft64(v3, 12) + bits.RotateLeft64(v4, 18)
		acc = xxh64Merge(acc, v1)
		acc = xxh64Merge(acc, v2)
		acc = xxh64Merge(acc, v3)
		acc = xxh64Merge(acc, v4)
	} else {
		acc = seed + xxPrime64_5
	}
	acc += uint64(n)
	for len(in) >= 8 {
		acc ^= xxh64Round(0, le64(in))
		acc = bits.RotateLeft64(acc, 27)*xxPrime64_1 + xxPrime64_4
		in = in[8:]
	}
	if len(in) >= 4 {
		acc ^= uint64(le32(in)) * xxPrime64_1
		acc = bits.RotateLeft64(acc, 23)*xxPrime64_2 + xxPrime64_3
		in = in[4:]
	}
	for _, c := range in {
		acc ^= uint64(c) * xxPrime64_5
		acc = bits.RotateLeft64(acc, 11) * xxPrime64_1
	}
	return xxh64Avalanche(acc)
}

// ---- XXH3 ----

func xxh3Avalanche(x uint64) uint64 {
	x ^= x >> 37
	x *= xxPrimeMX1
	x ^= x >> 32
	return x
}

func xxh3MixStep(data, secret []byte, seed uint64) uint64 {
	return mulFold64(le64(data)^(le64(secret)+seed), le64(data[8:])^(le64(secret[8:])-seed))
}

// xxh3Secret is the default secret, or for a long input hashed with a
// non-zero seed the secret derived from it.
func xxh3Secret(seed uint64) []byte {
	if seed == 0 {
		return xxh3DefaultSecret[:]
	}
	s := make([]byte, len(xxh3DefaultSecret))
	for i := 0; i < len(s); i += 16 {
		binary.LittleEndian.PutUint64(s[i:], le64(xxh3DefaultSecret[i:])+seed)
		binary.LittleEndian.PutUint64(s[i+8:], le64(xxh3DefaultSecret[i+8:])-seed)
	}
	return s
}

// xxh3LongAccumulate runs the large-input (> 240 bytes) loop over in and
// returns the eight accumulators.
func xxh3LongAccumulate(in, secret []byte) [8]uint64 {
	acc := [8]uint64{xxPrime32_3, xxPrime64_1, xxPrime64_2, xxPrime64_3, xxPrime64_4, xxPrime32_2, xxPrime64_5, xxPrime32_1}
	accumulate := func(stripe []byte, secretOffset int) {
		for i := range 8 {
			lane := le64(stripe[8*i:])
			v := lane ^ le64(secret[secretOffset+8*i:])
			acc[i^1] += lane
			acc[i] += (v & 0xFFFFFFFF) * (v >> 32)
		}
	}
	stripesPerBlock := (len(secret) - 64) / 8
	blockSize := 64 * stripesPerBlock
	scramble := secret[len(secret)-64:]
	off := 0
	// Every full block but the last is a round: accumulate, then scramble.
	for len(in)-off > blockSize {
		for st := range stripesPerBlock {
			accumulate(in[off+st*64:], st*8)
		}
		for i := range 8 {
			acc[i] ^= acc[i] >> 47
			acc[i] ^= le64(scramble[8*i:])
			acc[i] *= xxPrime32_1
		}
		off += blockSize
	}
	// The last block: its full stripes but the last, then the last 64 bytes
	// of the input, which may reach back into the previous block.
	for st := range (len(in) - off - 1) / 64 {
		accumulate(in[off+st*64:], st*8)
	}
	accumulate(in[len(in)-64:], len(secret)-71)
	return acc
}

func xxh3MergeAccs(acc [8]uint64, secret []byte, start uint64) uint64 {
	r := start
	for i := range 4 {
		r += mulFold64(acc[2*i]^le64(secret[16*i:]), acc[2*i+1]^le64(secret[16*i+8:]))
	}
	return xxh3Avalanche(r)
}

func xxh3_64(in []byte, seed uint64) uint64 {
	n := uint64(len(in))
	s := xxh3DefaultSecret[:]
	switch {
	case n == 0:
		return xxh64Avalanche(seed ^ le64(s[56:]) ^ le64(s[64:]))
	case n <= 3:
		combined := uint32(in[n-1]) | uint32(n)<<8 | uint32(in[0])<<16 | uint32(in[n>>1])<<24
		v := (uint64(le32(s)^le32(s[4:])) + seed) ^ uint64(combined)
		return xxh64Avalanche(v)
	case n <= 8:
		seed ^= uint64(bits.ReverseBytes32(uint32(seed))) << 32
		combined := uint64(le32(in[n-4:])) | uint64(le32(in))<<32
		v := ((le64(s[8:]) ^ le64(s[16:])) - seed) ^ combined
		v ^= bits.RotateLeft64(v, 49) ^ bits.RotateLeft64(v, 24)
		v *= xxPrimeMX2
		v ^= (v >> 35) + n
		v *= xxPrimeMX2
		v ^= v >> 28
		return v
	case n <= 16:
		lo := ((le64(s[24:]) ^ le64(s[32:])) + seed) ^ le64(in)
		hi := ((le64(s[40:]) ^ le64(s[48:])) - seed) ^ le64(in[n-8:])
		return xxh3Avalanche(n + bits.ReverseBytes64(lo) + hi + mulFold64(lo, hi))
	case n <= 128:
		acc := n * xxPrime64_1
		rounds := int((n-1)>>5) + 1
		for i := rounds - 1; i >= 0; i-- {
			acc += xxh3MixStep(in[16*i:], s[32*i:], seed)
			acc += xxh3MixStep(in[int(n)-16*i-16:], s[32*i+16:], seed)
		}
		return xxh3Avalanche(acc)
	case n <= 240:
		acc := n * xxPrime64_1
		for i := range 8 {
			acc += xxh3MixStep(in[16*i:], s[16*i:], seed)
		}
		acc = xxh3Avalanche(acc)
		for i := 8; i < int(n>>4); i++ {
			acc += xxh3MixStep(in[16*i:], s[16*(i-8)+3:], seed)
		}
		acc += xxh3MixStep(in[n-16:], s[119:], seed)
		return xxh3Avalanche(acc)
	}
	secret := xxh3Secret(seed)
	acc := xxh3LongAccumulate(in, secret)
	return xxh3MergeAccs(acc, secret[11:], n*xxPrime64_1)
}

// xxh3_128 returns the high and low halves of XXH3-128.
func xxh3_128(in []byte, seed uint64) (hi, lo uint64) {
	n := uint64(len(in))
	s := xxh3DefaultSecret[:]
	switch {
	case n == 0:
		lo = xxh64Avalanche(seed ^ le64(s[64:]) ^ le64(s[72:]))
		hi = xxh64Avalanche(seed ^ le64(s[80:]) ^ le64(s[88:]))
		return hi, lo
	case n <= 3:
		combined := uint32(in[n-1]) | uint32(n)<<8 | uint32(in[0])<<16 | uint32(in[n>>1])<<24
		l := (uint64(le32(s)^le32(s[4:])) + seed) ^ uint64(combined)
		h := (uint64(le32(s[8:])^le32(s[12:])) - seed) ^ uint64(bits.RotateLeft32(bits.ReverseBytes32(combined), 13))
		return xxh64Avalanche(h), xxh64Avalanche(l)
	case n <= 8:
		seed ^= uint64(bits.ReverseBytes32(uint32(seed))) << 32
		combined := uint64(le32(in)) | uint64(le32(in[n-4:]))<<32
		v := ((le64(s[16:]) ^ le64(s[24:])) + seed) ^ combined
		h, l := mul128(v, xxPrime64_1+(n<<2))
		h += l << 1
		l ^= h >> 3
		l ^= l >> 35
		l *= xxPrimeMX2
		l ^= l >> 28
		return xxh3Avalanche(h), l
	case n <= 16:
		val1 := ((le64(s[32:]) ^ le64(s[40:])) - seed) ^ le64(in) ^ le64(in[n-8:])
		val2 := ((le64(s[48:]) ^ le64(s[56:])) + seed) ^ le64(in[n-8:])
		mh, ml := mul128(val1, xxPrime64_1)
		l := ml + (n-1)<<54
		h := mh + val2 + uint64(uint32(val2))*(xxPrime32_2-1)
		l ^= bits.ReverseBytes64(h)
		mh2, ml2 := mul128(l, xxPrime64_2)
		l = ml2
		h = mh2 + h*xxPrime64_2
		return xxh3Avalanche(h), xxh3Avalanche(l)
	case n <= 240:
		acc0, acc1 := n*xxPrime64_1, uint64(0)
		mixTwo := func(d1, d2, sec []byte, seed uint64) {
			acc0 += xxh3MixStep(d1, sec, seed)
			acc1 += xxh3MixStep(d2, sec[16:], seed)
			acc0 ^= le64(d2) + le64(d2[8:])
			acc1 ^= le64(d1) + le64(d1[8:])
		}
		if n <= 128 {
			rounds := int((n-1)>>5) + 1
			for i := rounds - 1; i >= 0; i-- {
				mixTwo(in[16*i:], in[int(n)-16*i-16:], s[32*i:], seed)
			}
		} else {
			for i := range 4 {
				mixTwo(in[32*i:], in[32*i+16:], s[32*i:], seed)
			}
			acc0, acc1 = xxh3Avalanche(acc0), xxh3Avalanche(acc1)
			for i := 4; i < int(n>>5); i++ {
				mixTwo(in[32*i:], in[32*i+16:], s[32*(i-4)+3:], seed)
			}
			mixTwo(in[n-16:], in[n-32:], s[103:], -seed)
		}
		l := acc0 + acc1
		h := acc0*xxPrime64_1 + acc1*xxPrime64_4 + (n-seed)*xxPrime64_2
		return -xxh3Avalanche(h), xxh3Avalanche(l)
	}
	secret := xxh3Secret(seed)
	acc := xxh3LongAccumulate(in, secret)
	lo = xxh3MergeAccs(acc, secret[11:], n*xxPrime64_1)
	hi = xxh3MergeAccs(acc, secret[len(secret)-64-11:], ^(n * xxPrime64_2))
	return hi, lo
}

// xxHasher is a hash.Hash over an xxHash function. XXH3 picks its algorithm
// by the total length, so the input is buffered and hashed in Sum.
type xxHasher struct {
	buf  []byte
	size int
	sum  func([]byte) []byte
}

func newXXHasher(size int, sum func([]byte) []byte) hash.Hash {
	return &xxHasher{size: size, sum: sum}
}

func (x *xxHasher) Write(p []byte) (int, error) { x.buf = append(x.buf, p...); return len(p), nil }
func (x *xxHasher) Sum(b []byte) []byte         { return append(b, x.sum(x.buf)...) }
func (x *xxHasher) Reset()                      { x.buf = x.buf[:0] }
func (x *xxHasher) Size() int                   { return x.size }
func (x *xxHasher) BlockSize() int              { return 64 }

func newXXH64() hash.Hash {
	return newXXHasher(8, func(b []byte) []byte { return binary.BigEndian.AppendUint64(nil, xxh64(b, 0)) })
}

func newXXH3() hash.Hash {
	return newXXHasher(8, func(b []byte) []byte { return binary.BigEndian.AppendUint64(nil, xxh3_64(b, 0)) })
}

func newXXH128() hash.Hash {
	return newXXHasher(16, func(b []byte) []byte {
		hi, lo := xxh3_128(b, 0)
		return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, hi), lo)
	})
}
