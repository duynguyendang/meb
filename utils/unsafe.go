package utils

import "unsafe"

func BytesToString(b []byte) string {
	return string(b)
}

// BytesToStringZeroCopy converts a freshly allocated, immutable byte slice to
// a string without copying the bytes. The caller must guarantee that b is not
// modified after this call (Badger's ValueCopy result satisfies this).
func BytesToStringZeroCopy(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}
