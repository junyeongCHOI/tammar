package tammar

import (
	"os"
	"strings"
	"testing"
)

// The exported protocol leaves out the scripts that only clients run. Keep the copies alike.
func TestClientScriptsMatchTypeScript(t *testing.T) {
	source, err := os.ReadFile("../../src/shard-lua.ts")
	if os.IsNotExist(err) {
		t.Skip("the TypeScript source is not here")
	}
	check(t, err)
	for name, program := range map[string]string{"due": dueProbe, "deadline": deadlineProbe, "repair": repairProgram} {
		for line := range strings.Lines(program) {
			if line = strings.TrimSpace(line); !strings.Contains(string(source), line) {
				t.Errorf("the %s script has a line that TypeScript lacks: %q", name, line)
			}
		}
	}
}
