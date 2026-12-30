package vp8

// B_PRED encoding/decoding support for VP8 keyframes

// converts a 16x16 Y prediction mode to the equivalent sub-block mode for
// context purposes (RFC 6386 section 11.3 point 4)
func yModeToBMode(yMode int) int {
	switch yMode {
	case predDC:
		return bpredDC
	case predV:
		return bpredVE
	case predH:
		return bpredHE
	case predTM:
		return bpredTM
	default:
		return bpredDC
	}
}

// writes 16 sub-block modes using the KfYModeProb tree
func writeKFBPredModes(bw *boolWriter, modes [16]int, aboveCtx [4]int, leftCtx [4]int) {
	for i := 0; i < 16; i++ {
		by := i / 4
		bx := i % 4
		var above, left int
		if by > 0 {
			above = modes[(by-1)*4+bx]
		} else {
			above = aboveCtx[bx]
		}
		if bx > 0 {
			left = modes[by*4+bx-1]
		} else {
			left = leftCtx[by]
		}
		writeSubBlockMode(bw, modes[i], KfYModeProb[above][left][:])
	}
}

// writes a single sub-block mode using the bmode_tree
func writeSubBlockMode(bw *boolWriter, mode int, probs []uint8) {
	switch mode {
	case bpredDC:
		bw.writeBool(probs[0], false)
	case bpredTM:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], false)
	case bpredVE:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], false)
	case bpredHE:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], false)
		bw.writeBool(probs[4], false)
	case bpredRD:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], false)
		bw.writeBool(probs[4], true)
		bw.writeBool(probs[5], false)
	case bpredVR:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], false)
		bw.writeBool(probs[4], true)
		bw.writeBool(probs[5], true)
	case bpredLD:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], true)
		bw.writeBool(probs[6], false)
	case bpredVL:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], true)
		bw.writeBool(probs[6], true)
		bw.writeBool(probs[7], false)
	case bpredHD:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], true)
		bw.writeBool(probs[6], true)
		bw.writeBool(probs[7], true)
		bw.writeBool(probs[8], false)
	case bpredHU:
		bw.writeBool(probs[0], true)
		bw.writeBool(probs[1], true)
		bw.writeBool(probs[2], true)
		bw.writeBool(probs[3], true)
		bw.writeBool(probs[6], true)
		bw.writeBool(probs[7], true)
		bw.writeBool(probs[8], true)
	}
}

// reads a single sub-block mode from the bitstream
func readKFSubBlockMode(br *boolReader, probs []uint8) int {
	if !br.readBool(probs[0]) {
		return bpredDC
	}
	if !br.readBool(probs[1]) {
		return bpredTM
	}
	if !br.readBool(probs[2]) {
		return bpredVE
	}
	if !br.readBool(probs[3]) {
		// left subtree: HE, RD, VR
		if !br.readBool(probs[4]) {
			return bpredHE
		}
		if !br.readBool(probs[5]) {
			return bpredRD
		}
		return bpredVR
	}
	// right subtree: LD, VL, HD, HU
	if !br.readBool(probs[6]) {
		return bpredLD
	}
	if !br.readBool(probs[7]) {
		return bpredVL
	}
	if !br.readBool(probs[8]) {
		return bpredHD
	}
	return bpredHU
}

// reads 16 sub-block modes for a B_PRED macroblock
func readKFBPredModes(br *boolReader, aboveCtx [4]int, leftCtx [4]int) [16]int {
	var modes [16]int
	for i := 0; i < 16; i++ {
		by := i / 4
		bx := i % 4
		var above, left int
		if by > 0 {
			above = modes[(by-1)*4+bx]
		} else {
			above = aboveCtx[bx]
		}
		if bx > 0 {
			left = modes[by*4+bx-1]
		} else {
			left = leftCtx[by]
		}
		modes[i] = readKFSubBlockMode(br, KfYModeProb[above][left][:])
	}
	return modes
}

// selects the best sub-block mode for each 4x4 block in a MB. It performs
// prediction into a reconstructed buffer so subsequent blocks can reference the
// already-predicted pixels
func chooseBPredModes(
	src []byte, ctx []byte, stride int, mbX, mbY int,
	yDCQ, yACQ int,
) (modes [16]int, qcoeffs [16][16]int16, allZero bool) {
	// fast path: if the entire 16x16 block and its border context are uniform,
	// DC prediction is perfect for all sub-blocks with zero coefficients
	srcBase := mbY*16*stride + mbX*16
	val := src[srcBase]
	uniform := true
	for row := 0; row < 16; row++ {
		off := srcBase + row*stride
		for col := 0; col < 16; col++ {
			if src[off+col] != val {
				uniform = false
				goto slowPath
			}
		}
	}
	if uniform {
		// check border: above row must all be val (or match DC prediction
		// expectation)
		borderMatch := true
		if mbY > 0 {
			aboveRow := (mbY*16-1)*stride + mbX*16
			for col := 0; col < 16; col++ {
				if ctx[aboveRow+col] != val {
					borderMatch = false
					break
				}
			}
		} else {
			// top edge: DC uses only left or defaults to 128/127
			if mbX > 0 {
				// DC will use left only
				leftCol := mbX*16 - 1
				for row := 0; row < 16; row++ {
					if ctx[(mbY*16+row)*stride+leftCol] != val {
						borderMatch = false
						break
					}
				}
			} else {
				// corner MB: DC defaults to 128
				borderMatch = (val == 128)
			}
		}
		if borderMatch && mbX > 0 {
			leftCol := mbX*16 - 1
			for row := 0; row < 16; row++ {
				if ctx[(mbY*16+row)*stride+leftCol] != val {
					borderMatch = false
					break
				}
			}
		}
		if borderMatch {
			// all modes are DC with zero coefficients
			return modes, qcoeffs, true
		}
	}
slowPath:
	// process sub-blocks using ctx (recon buffer) directly for context
	allZero = true
	for i := 0; i < 16; i++ {
		by := i / 4
		bx := i % 4
		srcX := mbX*16 + bx*4
		srcY := mbY*16 + by*4

		// compute DC prediction from above and left context
		var dcSum int
		if srcY > 0 {
			aboveOff := (srcY-1)*stride + srcX
			dcSum += int(ctx[aboveOff]) + int(ctx[aboveOff+1]) + int(ctx[aboveOff+2]) + int(ctx[aboveOff+3])
		} else {
			dcSum += 127 * 4
		}
		if srcX > 0 {
			leftOff := srcY*stride + srcX - 1
			dcSum += int(ctx[leftOff]) + int(ctx[leftOff+stride]) + int(ctx[leftOff+2*stride]) + int(ctx[leftOff+3*stride])
		} else {
			dcSum += 129 * 4
		}
		dc := byte((dcSum + 4) >> 3)

		// check if DC prediction matches source exactly
		off0 := srcY*stride + srcX
		off1 := off0 + stride
		off2 := off1 + stride
		off3 := off2 + stride
		if src[off0] == dc && src[off0+1] == dc && src[off0+2] == dc && src[off0+3] == dc &&
			src[off1] == dc && src[off1+1] == dc && src[off1+2] == dc && src[off1+3] == dc &&
			src[off2] == dc && src[off2+1] == dc && src[off2+2] == dc && src[off2+3] == dc &&
			src[off3] == dc && src[off3+1] == dc && src[off3+2] == dc && src[off3+3] == dc {
			// perfect DC prediction - recon already correct from pre-copy
			continue
		}

		// DC prediction not perfect - compute coefficients
		allZero = false
		var block [16]int16
		for row := 0; row < 4; row++ {
			off := (srcY+row)*stride + srcX
			block[row*4] = int16(src[off]) - int16(dc)
			block[row*4+1] = int16(src[off+1]) - int16(dc)
			block[row*4+2] = int16(src[off+2]) - int16(dc)
			block[row*4+3] = int16(src[off+3]) - int16(dc)
		}
		dct := fdct4x4(block)
		qcoeffs[i][0] = quantize(dct[0], yDCQ)
		for j := 1; j < 16; j++ {
			qcoeffs[i][j] = quantize(dct[j], yACQ)
		}
		// dequantize for reconstruction
		var dqcoeffs [16]int16
		dqcoeffs[0] = qcoeffs[i][0] * int16(yDCQ)
		for j := 1; j < 16; j++ {
			dqcoeffs[j] = qcoeffs[i][j] * int16(yACQ)
		}
		residual := idct4x4(dqcoeffs)

		// store reconstructed pixels in recon buffer
		for row := 0; row < 4; row++ {
			off := (srcY+row)*stride + srcX
			for col := 0; col < 4; col++ {
				v := int(dc) + int(residual[row*4+col])
				if v < 0 {
					v = 0
				} else if v > 255 {
					v = 255
				}
				ctx[off+col] = byte(v)
			}
		}
	}
	return modes, qcoeffs, allZero
}

// encodes a full 4x4 block (DC+AC) for B_PRED mode
func encodeBPredBlock(bw *boolWriter, coeffs []int16, initCtx int) {
	last := -1
	for i := 15; i >= 0; i-- {
		if coeffs[zigzag[i]] != 0 {
			last = i
			break
		}
	}

	ctx := initCtx
	i := 0
	probs := DefaultCoeffProbs[3][coeffBand(i)][ctx]

	if i > last {
		bw.writeBool(probs[0], false)
		return
	}
	bw.writeBool(probs[0], true)

	for {
		probs = DefaultCoeffProbs[3][coeffBand(i)][ctx]
		v := coeffs[zigzag[i]]

		if v == 0 {
			bw.writeBool(probs[1], false)
			ctx = 0
			i++
			if i >= 16 {
				return
			}
			continue
		}

		bw.writeBool(probs[1], true)
		absV := v
		if absV < 0 {
			absV = -absV
		}
		encodeTokenValue(bw, probs, absV)
		bw.writeBool(128, v < 0)

		if absV == 1 {
			ctx = 1
		} else {
			ctx = 2
		}
		i++
		if i >= 16 {
			return
		}
		probs = DefaultCoeffProbs[3][coeffBand(i)][ctx]
		if i > last {
			bw.writeBool(probs[0], false)
			return
		}
		bw.writeBool(probs[0], true)
	}
}

// decodes a full 4x4 block (DC+AC) for B_PRED mode
func decodeBPredBlock(br *boolReader, coeffs []int16, probs *[4][8][3][11]uint8, initCtx int) bool {
	ctx := initCtx
	i := 0
	p := probs[3][coeffBand(i)][ctx]
	if !br.readBool(p[0]) {
		return false
	}
	hasNZ := false
	for {
		p = probs[3][coeffBand(i)][ctx]
		if !br.readBool(p[1]) {
			ctx = 0
			i++
			if i >= 16 {
				return hasNZ
			}
			continue
		}
		hasNZ = true
		absV := decodeTokenValue(br, p)
		if br.readBool(128) {
			coeffs[zigzag[i]] = -absV
		} else {
			coeffs[zigzag[i]] = absV
		}
		if absV == 1 {
			ctx = 1
		} else {
			ctx = 2
		}
		i++
		if i >= 16 {
			return hasNZ
		}
		p = probs[3][coeffBand(i)][ctx]
		if !br.readBool(p[0]) {
			return hasNZ
		}
	}
}

// extracts above/left/aboveLeft from the reconstructed frame for a sub-block
// during decoding
func getDecoderSubBlockContext(y []byte, yStride, mbX, mbY, bx, by int, above []byte, left []byte, al *byte) {
	px := mbX*16 + bx*4
	py := mbY*16 + by*4

	// above: 8 pixels (4 directly above + 4 above-right)
	if py > 0 {
		for col := 0; col < 8; col++ {
			c := px + col
			if c >= yStride {
				c = yStride - 1
			}
			above[col] = y[(py-1)*yStride+c]
		}
	} else {
		for col := range above {
			above[col] = 127
		}
	}

	// left: 4 pixels
	if px > 0 {
		for row := 0; row < 4; row++ {
			left[row] = y[(py+row)*yStride+px-1]
		}
	} else {
		for row := range left {
			left[row] = 129
		}
	}

	// above-left
	if px > 0 && py > 0 {
		*al = y[(py-1)*yStride+px-1]
	} else if py > 0 && px == 0 {
		*al = 129 // left edge: pixel at (py-1, -1) is in "left" region
	} else if py == 0 && px > 0 {
		*al = 127 // top edge: pixel at (-1, px-1) is in "above" region
	} else {
		*al = 128
	}
}
