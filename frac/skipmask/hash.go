package skipmask

import "hash/fnv"

func HashFilePath(filePath string) uint32 {
	hash := fnv.New32a()
	hash.Write([]byte(filePath))
	return hash.Sum32()
}
