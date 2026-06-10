package eventbus

import (
	"context"

	"github.com/GoHyperrr/mdk"
)

type Module struct{}

// NewModule creates a new instance of the event-bus module.
func NewModule() mdk.Module {
	return &Module{}
}

// ID returns the unique identifier for this module.
func (m *Module) ID() string {
	return "core.eventbus"
}

// Models returns the DB models for this module (none).
func (m *Module) Models() []any {
	return nil
}

// Routes returns HTTP routes for this module (none).
func (m *Module) Routes() []mdk.Route {
	return nil
}

// Init initializes the module with the runtime.
func (m *Module) Init(ctx context.Context, rt mdk.Runtime) error {
	if rt.Logger() != nil {
		rt.Logger().Info("event-bus provider registered", "id", m.ID())
	}
	return nil
}

// Shutdown performs cleanup on shutdown.
func (m *Module) Shutdown(ctx context.Context) error {
	return nil
}

func init() {
	mdk.Register(func() mdk.Module {
		return NewModule()
	})
}
