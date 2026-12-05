package authority

import (
	"context"
	"fmt"
)

// RetireDeletedWorkspace removes only authority metadata after the master's
// fresh post-lease HEAD proof. The permanent reservation is never removed.
func (p *Publisher) RetireDeletedWorkspace(ctx context.Context, volume string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !p.deleteReserved[volume] {
		return fmt.Errorf("authority retire: committed deletion reservation required")
	}
	if err := p.liveLeaseLocked(volume); err != nil {
		return err
	}
	if p.store != nil {
		retired, ok := p.store.(interface{ RetireDeletedVolume(string) error })
		if !ok {
			return fmt.Errorf("authority retire: store cannot retire records")
		}
		if err := retired.RetireDeletedVolume(volume); err != nil {
			return err
		}
	}
	for r := range p.replicas[volume] {
		p.setStateLocked(subKey{volumeID: volume, replicaID: r}, assignmentState{})
	}
	delete(p.workspace, volume)
	delete(p.writeSeqByVolume, volume)
	delete(p.workspaceUncertain, volume)
	delete(p.lostRanges, volume)
	p.refreshLeaseViewLocked(volume)
	return nil
}
