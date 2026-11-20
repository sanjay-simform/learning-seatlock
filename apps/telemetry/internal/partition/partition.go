// Package partition ports libs/messaging partitionForKey: FNV-1a 32-bit over
// UTF-16 code units (the TS side iterates charCodeAt). Parity is pinned by
// libs/messaging/src/lib/partition-key.golden.json.
package partition

import "unicode/utf16"

func PartitionForKey(key string, partitions int32) int32 {
	hash := uint32(0x811c9dc5)
	for _, u := range utf16.Encode([]rune(key)) {
		hash ^= uint32(u)
		hash *= 0x01000193
	}
	return int32(hash % uint32(partitions))
}
