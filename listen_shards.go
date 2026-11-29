package quic

// listenShards is the shard count for listeners whose Config leaves
// ListenerShards at zero. Zero picks one per available CPU, up to 16 (see
// Config.ListenerShards). Tests override it to run whole suites at a chosen
// count (PHOTON_LISTEN_SHARDS).
var listenShards = 0
