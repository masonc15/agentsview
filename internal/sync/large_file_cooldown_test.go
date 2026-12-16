package sync

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

func TestEngineMaxWorkersCap(t *testing.T) {
	database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = database.Close() })

	e2 := NewEngine(t.Context(), database, EngineConfig{MaxWorkers: 2})
	e2.workerCountOverride = 8
	assert.Equal(t, 2, e2.workerCount())

	e1 := NewEngine(t.Context(), database, EngineConfig{MaxWorkers: 1})
	e1.workerCountOverride = 8
	assert.Equal(t, 1, e1.workerCount())

	eAuto := NewEngine(t.Context(), database, EngineConfig{})
	eAuto.workerCountOverride = 4
	assert.Equal(t, 4, eAuto.workerCount())
}

func TestEngineLargeFileFullParseCooldown(t *testing.T) {
	dir := t.TempDir()
	piRoot := filepath.Join(dir, "pi-sessions")
	projDir := filepath.Join(piRoot, "--Users-test-proj--")
	require.NoError(t, os.MkdirAll(projDir, 0o755))

	sessionID := "019eb791-cf7d-75c1-8439-9ed74c122b99"
	sessionPath := filepath.Join(
		projDir,
		fmt.Sprintf("2026-12-16T12-00-00-000Z_%s.jsonl", sessionID),
	)

	pad := strings.Repeat("x", 2048)
	initial := strings.Join([]string{
		fmt.Sprintf(`{"type":"session","version":3,"id":%q,"timestamp":"2026-12-16T12:00:00.000Z","cwd":"/Users/test/proj"}`, sessionID),
		fmt.Sprintf(`{"type":"message","id":"m1","parentId":null,"timestamp":"2026-12-16T12:00:01.000Z","message":{"role":"user","content":"first message %s"}}`, pad),
	}, "\n") + "\n"
	require.NoError(t, os.WriteFile(sessionPath, []byte(initial), 0o644))

	database, err := db.Open(t.Context(), filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = database.Close() })

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	engine := NewEngine(t.Context(), database, EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentPi: {piRoot},
		},
		Machine:                    "local",
		LargeFileFullParseCooldown: 10 * time.Minute,
		LargeFileFullParseMinBytes: 1024,
	})
	engine.nowFunc = func() time.Time { return now }

	// First background sync indexes the large file and starts the cooldown.
	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{sessionPath}))
	storedID := "pi:" + sessionID
	msgs, err := database.GetAllMessages(t.Context(), storedID)
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	// Append a second message within the cooldown window; background sync defers.
	now = now.Add(2 * time.Minute)
	msg2 := `{"type":"message","id":"m2","parentId":"m1","timestamp":"2026-12-16T12:02:00.000Z","message":{"role":"user","content":"second message"}}` + "\n"
	appendFile(t, sessionPath, msg2)
	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{sessionPath}))
	msgs, err = database.GetAllMessages(t.Context(), storedID)
	require.NoError(t, err)
	require.Len(t, msgs, 1, "full parse should be deferred during cooldown")

	// Once cooldown expires, the next background sync picks up message 2
	// (proving deferral did not poison the skip cache).
	now = now.Add(9 * time.Minute)
	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{sessionPath}))
	msgs, err = database.GetAllMessages(t.Context(), storedID)
	require.NoError(t, err)
	require.Len(t, msgs, 2, "full parse should run after cooldown expires")

	// Explicit ReparsePathsContext bypasses cooldown immediately.
	now = now.Add(1 * time.Minute)
	msg3 := `{"type":"message","id":"m3","parentId":"m2","timestamp":"2026-12-16T12:12:00.000Z","message":{"role":"user","content":"third message"}}` + "\n"
	appendFile(t, sessionPath, msg3)
	require.NoError(t, engine.ReparsePathsContext(t.Context(), []string{sessionPath}))
	msgs, err = database.GetAllMessages(t.Context(), storedID)
	require.NoError(t, err)
	require.Len(t, msgs, 3, "explicit reparse must bypass large-file cooldown")
}
