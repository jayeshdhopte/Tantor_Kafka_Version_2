package expansion

import (
	"strings"
	"testing"
)

func capacityFixture(p Plan, bytes, inodes uint64) map[string]MountCapacity {
	out := map[string]MountCapacity{}
	for _, process := range p.Processes {
		paths := append([]string{}, process.DataPaths...)
		if process.MetadataPath != "" {
			paths = append(paths, process.MetadataPath)
		}
		paths = append(paths, process.LogPath)
		for _, path := range paths {
			out[path] = MountCapacity{Device: 1, AvailableBytes: bytes, AvailableInodes: inodes}
		}
	}
	return out
}
func TestFiveGiBNodeStorageFloorAppliesOncePerFilesystem(t *testing.T) {
	p := fixture()
	if err := ResourceBudget(p, 8*1024*1024*1024, capacityFixture(p, 4*1024*1024*1024, 30000)); err == nil {
		t.Fatal("less than 5GB accepted")
	}
	if err := ResourceBudget(p, 8*1024*1024*1024, capacityFixture(p, 5*1024*1024*1024, 9999)); err == nil {
		t.Fatal("less than the inode floor accepted")
	}
	if err := ResourceBudget(p, 8*1024*1024*1024, capacityFixture(p, 5*1024*1024*1024, 10000)); err != nil {
		t.Fatal(err)
	}
}
func TestCombinedMemoryAccountsForBothHeapsAndOSReserve(t *testing.T) {
	p := fixture()
	p.Processes[0].HeapXmx = "3g"
	p.Processes[1].HeapXmx = "3g"
	mounts := capacityFixture(p, 100*1024*1024*1024, 100000)
	if err := ResourceBudget(p, 7*1024*1024*1024, mounts); err == nil {
		t.Fatal("second heap or OS reserve omitted")
	}
	if err := ResourceBudget(p, 8*1024*1024*1024, mounts); err != nil {
		t.Fatal(err)
	}
}
func TestDistinctMountsAreReservedIndependentlyAndMissingPathsFail(t *testing.T) {
	p := fixture()
	mounts := capacityFixture(p, 5*1024*1024*1024, 10000)
	for _, path := range append(p.Processes[1].DataPaths, p.Processes[1].LogPath) {
		capacity := mounts[path]
		capacity.Device = 2
		mounts[path] = capacity
	}
	if err := ResourceBudget(p, 8*1024*1024*1024, mounts); err != nil {
		t.Fatal(err)
	}
	delete(mounts, p.Processes[0].DataPaths[0])
	if err := ResourceBudget(p, 8*1024*1024*1024, mounts); err == nil {
		t.Fatal("missing filesystem proof accepted")
	}
}

func TestCapacityFailureReportsTheActualCombinedReservation(t *testing.T) {
	p := fixture()
	err := ResourceBudget(p, 8*1024*1024*1024, capacityFixture(p, 4*1024*1024*1024, 30000))
	if err == nil || !strings.Contains(err.Error(), "required 5120 MiB") {
		t.Fatalf("missing actionable capacity detail: %v", err)
	}
}
