package server

// This file previously contained EventIDCacheKey functions for generating
// cache keys from event IDs. These have been removed as the cache now uses
// int64 event IDs directly as keys for better memory efficiency.
// See pkg/bitcache/cache.go for the new Cache[V] interface.
