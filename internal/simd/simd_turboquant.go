package simd

import "math"

// UnpackTQ2 unpacks 2-bit TurboQuant data.
func UnpackTQ2(src []byte, dst []float32, scale, bias float32) {
	if unpackTQ2Impl != nil {
		unpackTQ2Impl(src, dst, scale, bias)
	} else {
		UnpackTQ2Generic(src, dst, scale, bias)
	}
}

// UnpackTQ4 unpacks 4-bit TurboQuant data.
func UnpackTQ4(src []byte, dst []float32, scale, bias float32) {
	if unpackTQ4Impl != nil {
		unpackTQ4Impl(src, dst, scale, bias)
	} else {
		UnpackTQ4Generic(src, dst, scale, bias)
	}
}

// UnpackTQ8 unpacks 8-bit TurboQuant data.
func UnpackTQ8(src []byte, dst []float32, scale, bias float32) {
	if unpackTQ8Impl != nil {
		unpackTQ8Impl(src, dst, scale, bias)
	} else {
		UnpackTQ8Generic(src, dst, scale, bias)
	}
}

// UnpackTQ2Generic runs the unpack tq2 generic operation.
func UnpackTQ2Generic(src []byte, dst []float32, scale, bias float32) {
	n := len(dst)
	if n == 0 {
		return
	}
	var lut [4]float32
	for j := 0; j < 4; j++ {
		lut[j] = float32(j)*scale + bias
	}
	i := 0
	for ; i <= n-8; i += 8 {
		b0 := src[i/4]
		b1 := src[i/4+1]
		dst[i] = lut[b0&0x03]
		dst[i+1] = lut[(b0>>2)&0x03]
		dst[i+2] = lut[(b0>>4)&0x03]
		dst[i+3] = lut[(b0>>6)&0x03]
		dst[i+4] = lut[b1&0x03]
		dst[i+5] = lut[(b1>>2)&0x03]
		dst[i+6] = lut[(b1>>4)&0x03]
		dst[i+7] = lut[(b1>>6)&0x03]
	}
	for ; i < n; i++ {
		val := (src[i/4] >> (uint(i%4) * 2)) & 0x03
		dst[i] = lut[val]
	}
}

// UnpackTQ4Generic runs the unpack tq4 generic operation.
func UnpackTQ4Generic(src []byte, dst []float32, scale, bias float32) {
	n := len(dst)
	if n == 0 {
		return
	}
	var lut [16]float32
	for j := 0; j < 16; j++ {
		lut[j] = float32(j)*scale + bias
	}
	i := 0
	for ; i <= n-8; i += 8 {
		b0 := src[i/2]
		b1 := src[i/2+1]
		b2 := src[i/2+2]
		b3 := src[i/2+3]
		dst[i] = lut[b0&0x0F]
		dst[i+1] = lut[b0>>4]
		dst[i+2] = lut[b1&0x0F]
		dst[i+3] = lut[b1>>4]
		dst[i+4] = lut[b2&0x0F]
		dst[i+5] = lut[b2>>4]
		dst[i+6] = lut[b3&0x0F]
		dst[i+7] = lut[b3>>4]
	}
	for ; i < n; i++ {
		var val byte
		if i%2 == 0 {
			val = src[i/2] & 0x0F
		} else {
			val = src[i/2] >> 4
		}
		dst[i] = lut[val]
	}
}

// UnpackTQ8Generic runs the unpack tq8 generic operation.
func UnpackTQ8Generic(src []byte, dst []float32, scale, bias float32) {
	n := len(dst)
	if n == 0 {
		return
	}
	var lut [256]float32
	for j := 0; j < 256; j++ {
		lut[j] = float32(j)*scale + bias
	}
	i := 0
	for ; i <= n-8; i += 8 {
		dst[i] = lut[src[i]]
		dst[i+1] = lut[src[i+1]]
		dst[i+2] = lut[src[i+2]]
		dst[i+3] = lut[src[i+3]]
		dst[i+4] = lut[src[i+4]]
		dst[i+5] = lut[src[i+5]]
		dst[i+6] = lut[src[i+6]]
		dst[i+7] = lut[src[i+7]]
	}
	for ; i < n; i++ {
		dst[i] = lut[src[i]]
	}
}

// PackTQ2 packs float32 data into 2-bit TurboQuant format.
func PackTQ2(src []float32, dst []byte) {
	if packTQ2Impl != nil {
		packTQ2Impl(src, dst)
	} else {
		PackTQ2Generic(src, dst)
	}
}

// PackTQ4 packs float32 data into 4-bit TurboQuant format.
func PackTQ4(src []float32, dst []byte) {
	if packTQ4Impl != nil {
		packTQ4Impl(src, dst)
	} else {
		PackTQ4Generic(src, dst)
	}
}

// PackTQ8 packs float32 data into 8-bit TurboQuant format.
func PackTQ8(src []float32, dst []byte) {
	if packTQ8Impl != nil {
		packTQ8Impl(src, dst)
	} else {
		PackTQ8Generic(src, dst)
	}
}

// PackTQ2Generic runs the pack tq2 generic operation.
func PackTQ2Generic(src []float32, dst []byte) {
	// New grid: theta = q*pi/2 - 3*pi/4  =>  q = (theta + 3*pi/4) * 2/pi
	invScale := float32(2.0 / math.Pi)
	offset := float32(3.0 * math.Pi / 4.0)
	for i := 0; i < len(src); i += 4 {
		var b byte
		for j := 0; j < 4; j++ {
			if i+j < len(src) {
				qf := (src[i+j] + offset) * invScale
				if qf < 0 {
					qf = 0
				} else if qf > 3 {
					qf = 3
				}
				q := byte(qf + 0.5)
				b |= (q << (uint(j) * 2))
			}
		}
		dst[i/4] = b
	}
}

// PackTQ4Generic runs the pack tq4 generic operation.
func PackTQ4Generic(src []float32, dst []byte) {
	maxVal := float32(15)
	inv2Pi := float32(1.0 / (2 * math.Pi))
	pi32 := float32(math.Pi)
	for i := 0; i < len(src); i += 2 {
		norm1 := (src[i] + pi32) * inv2Pi
		if norm1 < 0 {
			norm1 = 0
		} else if norm1 > 1 {
			norm1 = 1
		}
		q1 := byte(norm1*maxVal + 0.5)
		var q2 byte
		if i+1 < len(src) {
			norm2 := (src[i+1] + pi32) * inv2Pi
			if norm2 < 0 {
				norm2 = 0
			} else if norm2 > 1 {
				norm2 = 1
			}
			q2 = byte(norm2*maxVal + 0.5)
		}
		dst[i/2] = q1 | (q2 << 4)
	}
}

// PackTQ8Generic runs the pack tq8 generic operation.
func PackTQ8Generic(src []float32, dst []byte) {
	maxVal := float32(255)
	inv2Pi := float32(1.0 / (2 * math.Pi))
	pi32 := float32(math.Pi)
	for i, val := range src {
		norm := (val + pi32) * inv2Pi
		if norm < 0 {
			norm = 0
		} else if norm > 1 {
			norm = 1
		}
		dst[i] = byte(norm*maxVal + 0.5)
	}
}

func l2SquaredTQCorrectionGeneric(query, recon []float32, qjlBits []byte, correction float32, n int) float32 {
	var sum float32
	maxQJL := len(qjlBits) * 8
	i := 0
	// 8x unrolling
	for ; i <= n-8; i += 8 {
		var bits byte
		if (i / 8) < len(qjlBits) {
			bits = qjlBits[i/8]
		}
		for j := 0; j < 8; j++ {
			idx := i + j
			val := recon[idx]
			if idx < maxQJL {
				// Branchless sign (same exactness argument as
				// tqApplyQJLCorrection): ±correction via multiplication.
				val += correction * (2*float32((bits>>uint(j))&1) - 1)
			}
			diff := query[idx] - val
			sum += diff * diff
		}
	}
	// Remainder
	for ; i < n; i++ {
		val := recon[i]
		if i < maxQJL {
			val += correction * (2*float32((qjlBits[i/8]>>(i%8))&1) - 1)
		}
		diff := query[i] - val
		sum += diff * diff
	}
	return sum
}
