package s3

import (
	"encoding/base64"
	"testing"
)

// xxhSanityBuffer is the input of the xxHash sanity tests: fillTestBuffer of
// tests/sanity_test.c, 4096+64+1 bytes.
func xxhSanityBuffer() []byte {
	const prime32, prime64 = 2654435761, 11400714785074694797
	buf := make([]byte, 4096+64+1)
	gen := uint64(prime32)
	for i := range buf {
		buf[i] = byte(gen >> 56)
		gen *= prime64
	}
	return buf
}

func TestXXH64Vectors(t *testing.T) {
	buf := xxhSanityBuffer()
	for _, v := range xxh64Vectors {
		if got := xxh64(buf[:v.len], v.seed); got != v.result {
			t.Errorf("XXH64(len %d, seed %#x) = %#016x, want %#016x", v.len, v.seed, got, v.result)
		}
	}
}

func TestXXH3Vectors(t *testing.T) {
	buf := xxhSanityBuffer()
	for _, v := range xxh3Vectors {
		if got := xxh3_64(buf[:v.len], v.seed); got != v.result {
			t.Errorf("XXH3_64(len %d, seed %#x) = %#016x, want %#016x", v.len, v.seed, got, v.result)
		}
	}
}

func TestXXH128Vectors(t *testing.T) {
	buf := xxhSanityBuffer()
	for _, v := range xxh128Vectors {
		if hi, lo := xxh3_128(buf[:v.len], v.seed); hi != v.hi || lo != v.lo {
			t.Errorf("XXH128(len %d, seed %#x) = %#016x%016x, want %#016x%016x", v.len, v.seed, hi, lo, v.hi, v.lo)
		}
	}
}

// The wire form is the canonical big-endian digest, base64-encoded, as the
// AWS CRT (aws-checksums) writes it; XXH128 is the high half first.
func TestXXHashWireForm(t *testing.T) {
	for _, c := range []struct{ algorithm, want string }{
		// XXH64("") = EF46DB3751D8E999, XXH3_64("") = 2D06800538D394C2,
		// XXH128("") = 99AA06D3014798D8 6001C324468D497F (sanity vectors).
		{algoXXHASH64, "70bbN1HY6Zk="},
		{algoXXHASH3, "LQaABTjTlMI="},
		{algoXXHASH128, "maoG0wFHmNhgAcMkRo1Jfw=="},
	} {
		if got := computeChecksum(c.algorithm, nil); got != c.want {
			raw, _ := base64.StdEncoding.DecodeString(got)
			t.Errorf("%s(\"\") = %s (%x), want %s", c.algorithm, got, raw, c.want)
		}
	}
}
