package app

import (
	"errors"
	"testing"
)

func TestSourceBuildReleaseComparison(t *testing.T) {
	const revision = "3a541f55d51b50507c7c216a765cba96bbc8cb6a"
	updater := &selfUpdater{
		version: "v0.3.19", revision: revision, mode: updateMode("v0.3.19", revision),
		release: &githubRelease{TagName: "v0.3.19"},
	}
	status := updater.statusLocked()
	if status.Current != "v0.3.19" || status.Revision != revision || status.Mode != "development" || status.Available {
		t.Fatalf("same release: %+v", status)
	}
	updater.release.TagName = "v0.3.20"
	if status := updater.statusLocked(); !status.Available || status.Latest != "v0.3.20" {
		t.Fatalf("new upstream release: %+v", status)
	}
	var conflict updateConflictError
	if _, err := updater.ApplyUpdate(t.Context()); !errors.As(err, &conflict) {
		t.Fatalf("source image update mode allowed applying an upstream release: %v", err)
	}
}

func TestReleaseCheckTransportDirect(t *testing.T) {
	updater := &selfUpdater{proxy: func() string {
		t.Fatal("direct release check consulted the generation proxy")
		return ""
	}}
	transport, err := updater.newReleaseCheckTransport(true)
	if err != nil {
		t.Fatal(err)
	}
	if transport.Proxy != nil {
		t.Fatal("release check should connect directly")
	}
}
