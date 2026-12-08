/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package common

import (
	"bytes"
	"os"
)

// zeroBlock is the reference block IsAllZero compares
// against.
var zeroBlock [4096]byte

// IsAllZero checks if a byte slice contains only zeros.
// It compares block-wise against a zero block so the
// scan uses the vectorized bytes.Equal instead of a
// byte-at-a-time loop.
func IsAllZero(data []byte) bool {
	for len(data) > len(zeroBlock) {
		if !bytes.Equal(data[:len(zeroBlock)], zeroBlock[:]) {
			return false
		}
		data = data[len(zeroBlock):]
	}
	return bytes.Equal(data, zeroBlock[:len(data)])
}

const zeroBufSize = 1 << 20 // 1 MB

// WriteZeros writes zeros in 1 MB chunks to f at offset.
func WriteZeros(f *os.File, offset, length int64) error {
	buf := make([]byte, zeroBufSize)
	for length > 0 {
		n := min(int64(len(buf)), length)
		if _, err := f.WriteAt(buf[:n], offset); err != nil {
			return err
		}
		offset += n
		length -= n
	}
	return nil
}
