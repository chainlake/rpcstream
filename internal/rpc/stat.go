package rpc

// PhaseStat carries per-cursor RPC timing into engine phase timings.
type PhaseStat struct {
	RPCRequests int
	RPCMs       float64
	RPCQueueMs  float64
}
