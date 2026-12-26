package ferricstore

const (
	// nativeFirstWaitingLane is the first lane for commands that wait at the
	// server, far from the lanes of all others.
	nativeFirstWaitingLane = uint32(1 << 20)
	// nativeMaxWaitingLanes is half of the 1,024 lanes a server allows a
	// connection.
	nativeMaxWaitingLanes = 512
)

// nativeWaitingLanes gives each command that waits at the server a lane of its
// own. The server does the commands of a lane one after the other, so a command
// that waits would hold up all that come after it there.
type nativeWaitingLanes struct {
	// allowed is the most lanes to use, once the server has said how many it
	// takes; before that it is nativeMaxWaitingLanes.
	allowed    *uint32
	used       uint32
	free       []uint32
	generation uint64
}

// waits reports whether a command with this budget can wait at the server.
func (b nativeRequestBudget) waits() bool {
	return b.disableDefault || b.extension > 0
}

// waitingLane takes a lane for an auto-routed request that may wait at the
// server, and returns laneID for one that does not, has an explicit lane, or
// when all waiting lanes are taken. giveBack must be called when the answer is
// there; it is nil when there is nothing to give back.
func (e *NativeExecutor) waitingLane(laneID uint32, budget nativeRequestBudget) (lane uint32, giveBack func()) {
	if laneID != nativeAutoLaneID || !budget.waits() {
		return laneID, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	lanes := &e.waitingLanes
	limit := uint32(nativeMaxWaitingLanes)
	if lanes.allowed != nil {
		limit = *lanes.allowed
	}
	if last := len(lanes.free) - 1; last >= 0 {
		lane = lanes.free[last]
		lanes.free = lanes.free[:last]
	} else if lanes.used < limit {
		lane = nativeFirstWaitingLane + lanes.used
		lanes.used++
	} else {
		return laneID, nil
	}
	gen := lanes.generation
	returned := false
	return lane, func() {
		e.mu.Lock()
		if !returned && lanes.generation == gen {
			returned = true
			lanes.free = append(lanes.free, lane)
		}
		e.mu.Unlock()
	}
}

// resetWaitingLanesLocked discards lanes from a closed or replaced connection
// so stale giveBack callbacks cannot leak across reconnects. Caller must hold e.mu.
func (e *NativeExecutor) resetWaitingLanesLocked() {
	e.waitingLanes.allowed = nil
	e.waitingLanes.used = 0
	e.waitingLanes.free = nil
	e.waitingLanes.generation++
}

// limitWaitingLanesLocked resets the pool and keeps within the lanes the server
// allows a connection; 0 means that it did not say. Returns the number of
// waiting lanes reserved out of serverLanes. Caller must hold e.mu.
func (e *NativeExecutor) limitWaitingLanesLocked(serverLanes uint32) uint32 {
	e.resetWaitingLanesLocked()
	if serverLanes == 0 {
		return 0
	}
	allowed := min(nativeMaxWaitingLanes, serverLanes/2)
	e.waitingLanes.allowed = &allowed
	return allowed
}
