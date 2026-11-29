package quic

// listenShards is how many owner shards ListenAddr runs a plain listener on
// (one socket, no preferred addresses, no multipath). Sharding stays off until
// cross-shard stateless resets and its default are settled (docs/SHARDING.md,
// phase 3); tests set it to run whole suites sharded.
var listenShards = 1
