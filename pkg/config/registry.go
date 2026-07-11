package config

import (
	"context"
	"fmt"
	"sync"

	"github.com/vuon-web/go-event/pkg/broker"
)

// Factory constructs a broker.Broker for a registered Driver.
type Factory func(ctx context.Context, cfg Config) (broker.Broker, error)

var (
	mu       sync.RWMutex
	registry = map[Driver]Factory{}
)

// Register makes a backend available under the given driver name. Transport
// packages call this from init(), so the way to make a driver available is
// to blank-import its package, e.g.:
//
//	import _ "github.com/vuon-web/go-event/pkg/transport/nats"
func Register(driver Driver, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	registry[driver] = f
}

// Open builds a broker.Broker for cfg.Driver. Switching infrastructure is a
// config change (cfg.Driver, cfg.URL) plus swapping which transport package
// is blank-imported — pkg/event and business code never change.
func Open(ctx context.Context, cfg Config) (broker.Broker, error) {
	mu.RLock()
	f, ok := registry[cfg.Driver]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("config: unknown driver %q (forgot a blank import of its transport package?)", cfg.Driver)
	}
	return f(ctx, cfg)
}
