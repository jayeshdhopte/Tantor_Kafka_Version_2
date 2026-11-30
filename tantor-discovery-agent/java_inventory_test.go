package main

import "testing"

func TestJavaTaskInventoryExcludesRetiredCachedServices(t *testing.T) {
	current := []DiscoveredCluster{{PropsFile: "/current/kafka.properties", IsRunning: true}}
	historical := append(append([]DiscoveredCluster{}, current...), DiscoveredCluster{PropsFile: "/retired/controller.properties", IsRunning: true})
	for _, command := range []string{"JAVA_UPGRADE", "STAGE_JAVA", "REMOVE_JAVA"} {
		got := managedTaskInventory(command, current, historical)
		if len(got) != 1 || got[0].PropsFile != current[0].PropsFile {
			t.Fatalf("%s used stale recovery inventory: %+v", command, got)
		}
		if got := managedTaskInventory(command, nil, historical); len(got) != 0 {
			t.Fatalf("%s resurrected retired records with no current discovery", command)
		}
	}
	if got := managedTaskInventory("READ_KAFKA_PROPERTIES", current, historical); len(got) != 2 {
		t.Fatal("non-Java recovery inventory changed")
	}
}
