package node

// SetBandwidthCap throttles the peer link to nodeID to mbps megabits per
// second (0 clears). It is a local setting on this agent's peer manager: the
// head calls it for the link it uses to reach a node, which is what the
// `weave ... throttle` API and `weave bench --throttle` exercise.
func (a *Agent) SetBandwidthCap(nodeID string, mbps float64) {
	if a.pm == nil {
		return
	}
	a.pm.SetBandwidthCap(nodeID, mbps)
}
