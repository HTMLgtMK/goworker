package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

type testMemoryProfile struct {
	owner     memory.OwnerID
	dataDir   string
	domain    string
	cutover   bool
	activated bool
}

func (p *testMemoryProfile) OwnerID() memory.OwnerID { return p.owner }
func (p *testMemoryProfile) DataDir() string         { return p.dataDir }
func (p *testMemoryProfile) CutoverDomain() (string, bool) {
	return p.domain, p.cutover
}
func (p *testMemoryProfile) ResolveBackend(configured string) (string, error) { return configured, nil }
func (p *testMemoryProfile) ActivateCutover(domain string) error {
	p.domain = domain
	p.cutover = true
	p.activated = true
	return nil
}

func TestOpenServiceMemoryImportsBeforePublishingCutover(t *testing.T) {
	dataDir := t.TempDir()
	legacy, err := memory.NewClient(dataDir, 10)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := legacy.AddFact(&memory.Fact{
		ID: "legacy-fact", Topic: "migration", Content: "profile data is imported", Source: "user",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		_ = legacy.Close()
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Dir = dataDir
	profile := &testMemoryProfile{
		owner:   memory.OwnerID("owner_0123456789abcdef0123456789abcdef"),
		dataDir: dataDir,
	}
	plugin := NewPluginWithMemoryProfile(cfg, runtimeconfig.Paths{}, profile)

	if err := plugin.openServiceMemory(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if plugin.memoryStore != nil {
			_ = plugin.memoryStore.Close()
		}
	})
	if !profile.activated || profile.domain != runtimeconfig.MemoryBackendService {
		t.Fatalf("cutover not activated: %+v", profile)
	}
	if plugin.memoryService == nil || plugin.memoryAuthority.OwnerID() != profile.owner {
		t.Fatal("service and profile authority were not composed")
	}
	items, err := plugin.memoryService.Search(context.Background(), memory.Actor{Kind: memory.ActorOperator, ID: "test"}, memory.SearchQuery{
		Text: "imported", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Limit: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Content != "profile data is imported" {
		t.Fatalf("imported items = %+v", items)
	}
}

func TestOpenCutoverServiceMemoryFailsWhenDatabaseIsMissing(t *testing.T) {
	dataDir := t.TempDir()
	profile := &testMemoryProfile{
		owner:   memory.OwnerID("owner_0123456789abcdef0123456789abcdef"),
		dataDir: dataDir,
		domain:  runtimeconfig.MemoryBackendService,
		cutover: true,
	}
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Dir = dataDir
	plugin := NewPluginWithMemoryProfile(cfg, runtimeconfig.Paths{}, profile)

	if err := plugin.openServiceMemory(); err == nil {
		t.Fatal("expected missing cutover database to fail closed")
	}
	if _, err := os.Stat(filepath.Join(dataDir, memoryServiceDatabaseName)); !os.IsNotExist(err) {
		t.Fatalf("missing cutover database was created: %v", err)
	}
}
