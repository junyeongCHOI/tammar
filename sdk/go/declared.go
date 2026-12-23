package tammar

import (
	"context"
	"maps"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"
)

const lossCheck = 5 * time.Second

var missingGroup = regexp.MustCompile(`unknown consumer group|no subscriber for event type|required consumer group missing or not subscribed`)

type groupID struct{ lane, name string }

// declaredGroups holds the consumer groups that this client created. A data loss also removes the
// store's birth mark, which tells a lost group from a deleted one.
type declaredGroups struct {
	call     func(context.Context, string, params, ...string) (message, error)
	mu       sync.Mutex
	configs  map[groupID]params // Entries are replaced, never changed.
	born     string
	checking sync.Mutex
	checked  time.Time
	restored time.Time
	again    bool // The last check's answer.
}

func (d *declaredGroups) empty() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.configs) == 0
}

// note remembers a successful edit.
func (d *declaredGroups) note(ctx context.Context, op string, p params) {
	id := groupID{str(p["lane"]), str(p["name"])}
	d.mu.Lock()
	config, known := d.configs[id]
	switch op {
	case "e:create":
		config, _ = p["config"].(params)
		d.configs[id] = config
	case "g:deleteConsumer":
		delete(d.configs, id)
	case "e:filters", "e:rate", "e:pause":
		if !known {
			break
		}
		config = maps.Clone(config)
		for _, key := range []string{"filters", "capacity", "seconds", "paused"} {
			if value, ok := p[key]; ok {
				config[key] = value
			}
		}
		d.configs[id] = config
	}
	unmarked := op == "e:create" && d.born == ""
	d.mu.Unlock()
	if !unmarked {
		return
	}
	// Without a mark, a missing group counts as deleted.
	if born, err := d.mark(ctx); err == nil {
		d.mu.Lock()
		if d.born == "" {
			d.born = born
		}
		d.mu.Unlock()
	}
}

func (d *declaredGroups) mark(ctx context.Context) (string, error) {
	m, err := d.call(ctx, "e:born", params{})
	if valkey.IsValkeyNil(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return m.ToString()
}

// recover reports whether to send a refused call again. Nothing of it was executed.
func (d *declaredGroups) recover(ctx context.Context, err error) bool {
	if err == nil || !missingGroup.MatchString(err.Error()) || d.empty() {
		return false
	}
	start := time.Now()
	d.checking.Lock()
	defer d.checking.Unlock()
	if d.checked.After(start) {
		return d.again // Another call checked during the wait.
	}
	again, err := d.check(ctx)
	return again && err == nil
}

// idle looks for a data loss now and then, since dispatch reads report no missing group.
func (d *declaredGroups) idle(ctx context.Context) error {
	if d.empty() || !d.checking.TryLock() {
		return nil
	}
	defer d.checking.Unlock()
	if time.Since(d.checked) < lossCheck {
		return nil
	}
	_, err := d.check(ctx)
	return err
}

func (d *declaredGroups) check(ctx context.Context) (bool, error) {
	born, err := d.mark(ctx)
	if err != nil {
		return false, err
	}
	d.mu.Lock()
	configs, lost := maps.Clone(d.configs), d.born != "" && d.born != born
	d.mu.Unlock()
	if lost {
		for id, config := range configs {
			_, err := d.call(ctx, "e:create", params{"lane": id.lane, "name": id.name, "config": config})
			// Another client recreated it with settings of its own.
			if err != nil && !strings.Contains(err.Error(), "already has") {
				return false, err
			}
		}
		if born, err = d.mark(ctx); err != nil {
			return false, err
		}
		d.mu.Lock()
		d.born = born
		d.mu.Unlock()
		d.restored = time.Now()
	}
	d.checked = time.Now()
	d.again = !d.restored.IsZero() && time.Since(d.restored) < lossCheck
	return d.again, nil
}
