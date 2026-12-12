package lifecycle

import (
	"fmt"
	"os"
	"path/filepath"
)

// MasterStores contains the lifecycle stores opened together by blockmaster.
type MasterStores struct {
	Volumes           *FileStore
	Nodes             *NodeInventoryStore
	Placements        *PlacementIntentStore
	WorkspaceBindings *WorkspaceBindingStore
	Deletions         *DeletionReservationStore
}

// OpenMasterStores opens all lifecycle stores beneath the master's state directory.
func OpenMasterStores(dir string) (*MasterStores, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty dir", ErrInvalidVolumeSpec)
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("lifecycle: resolve store path: %w", err)
	}
	volumesDir := filepath.Join(root, "volumes")
	nodesDir := filepath.Join(root, "nodes")
	placementsDir := filepath.Join(root, "placements")
	bindingsDir := filepath.Join(root, "workspace-bindings")
	deletionsDir := filepath.Join(root, "deletion-reservations")

	// Create every directory before syncing parents. A later MkdirAll would
	// otherwise change a directory whose barrier we already reused.
	for _, path := range []string{volumesDir, nodesDir, placementsDir, bindingsDir, deletionsDir} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			return nil, fmt.Errorf("lifecycle: mkdir %q: %w", path, err)
		}
	}

	synced := make(map[string]bool)
	syncParent := func(path string) error {
		if synced[path] {
			return nil
		}
		if err := syncBindingParent(path); err != nil {
			return err
		}
		synced[path] = true
		return nil
	}
	for _, path := range []string{volumesDir, nodesDir, placementsDir} {
		syncStoreAncestors(path, syncParent)
	}

	// The per-store recovery barriers are independent of the ancestor walk.
	volumes, err := loadFileStore(volumesDir)
	if err != nil {
		return nil, err
	}
	nodes, err := loadNodeInventoryStore(nodesDir)
	if err != nil {
		return nil, err
	}
	placements, err := loadPlacementIntentStore(placementsDir)
	if err != nil {
		return nil, err
	}
	bindings, err := openWorkspaceBindingStore(bindingsDir, syncParent)
	if err != nil {
		return nil, err
	}
	deletions, err := openDeletionReservationStore(deletionsDir, syncParent)
	if err != nil {
		return nil, err
	}
	return &MasterStores{
		Volumes:           volumes,
		Nodes:             nodes,
		Placements:        placements,
		WorkspaceBindings: bindings,
		Deletions:         deletions,
	}, nil
}
