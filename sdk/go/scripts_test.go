package tammar

import (
	"os"
	"strings"
	"testing"
)

// The exported protocol leaves out the scripts that only clients run. Keep the copies alike.
func TestClientScriptsMatchTypeScript(t *testing.T) {
	for path, program := range map[string]string{
		"due-probe.ts": dueProbe, "engine.ts": deadlineProbe, "shard-repair.ts": repairProgram,
	} {
		source, err := os.ReadFile("../../src/" + path)
		if os.IsNotExist(err) {
			t.Skip("the TypeScript source is not here")
		}
		check(t, err)
		for line := range strings.Lines(program) {
			if line = strings.TrimSpace(line); !strings.Contains(string(source), line) {
				t.Errorf("%s has no line %q", path, line)
			}
		}
	}
}
