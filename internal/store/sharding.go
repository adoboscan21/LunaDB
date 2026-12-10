package store

import "hash/fnv"

// GetShardID calcula la partición correspondiente para una llave dada.
// Utiliza FNV-1a con aritmética sin signo para evitar índices negativos en arquitecturas de 32 bits.
func GetShardID(key string, numShards int) int {
	if numShards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(numShards))
}
