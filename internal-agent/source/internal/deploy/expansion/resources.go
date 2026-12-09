package expansion

import "fmt"

type MountCapacity struct {
	Device          uint64
	AvailableBytes  uint64
	AvailableInodes uint64
}

// ResourceBudget applies one node-level disk/inode floor per actual filesystem.
// Broker and controller paths on the same filesystem share that capacity floor.
func ResourceBudget(p Plan, availableMemory uint64, mounts map[string]MountCapacity) error {
	requiredMemory := p.ResourcePolicy.OSReserveMB * 1024 * 1024
	for _, process := range p.Processes {
		heap, err := HeapBytes(process.HeapXmx)
		if err != nil {
			return err
		}
		if heap > ^uint64(0)-requiredMemory {
			return fmt.Errorf("combined memory requirement overflow")
		}
		requiredMemory += heap
	}
	minimum := p.ResourcePolicy.MinAvailableMemoryMB * 1024 * 1024
	if minimum > requiredMemory {
		requiredMemory = minimum
	}
	if availableMemory < requiredMemory {
		return fmt.Errorf("available memory cannot cover all planned heaps and the reviewed OS reserve: available %d MiB, required %d MiB", availableMemory/(1024*1024), requiredMemory/(1024*1024))
	}
	type budget struct {
		capacity MountCapacity
	}
	byDevice := map[uint64]*budget{}
	for _, process := range p.Processes {
		paths := append([]string{}, process.DataPaths...)
		if process.MetadataPath != "" {
			paths = append(paths, process.MetadataPath)
		}
		paths = append(paths, process.LogPath)
		for _, path := range paths {
			capacity, exists := mounts[path]
			if !exists {
				return fmt.Errorf("candidate filesystem observation is incomplete")
			}
			entry := byDevice[capacity.Device]
			if entry == nil {
				entry = &budget{capacity: capacity}
				byDevice[capacity.Device] = entry
			} else if capacity.AvailableBytes < entry.capacity.AvailableBytes {
				entry.capacity.AvailableBytes = capacity.AvailableBytes
			}
			if capacity.AvailableInodes < entry.capacity.AvailableInodes {
				entry.capacity.AvailableInodes = capacity.AvailableInodes
			}
		}
	}
	for _, entry := range byDevice {
		if entry.capacity.AvailableBytes < p.ResourcePolicy.MinDiskGB*1024*1024*1024 || entry.capacity.AvailableInodes < p.ResourcePolicy.MinInodes {
			return fmt.Errorf("filesystem is below the node storage floor: available %d MiB and %d inodes; required %d MiB and %d inodes", entry.capacity.AvailableBytes/(1024*1024), entry.capacity.AvailableInodes, p.ResourcePolicy.MinDiskGB*1024, p.ResourcePolicy.MinInodes)
		}
	}
	return nil
}
