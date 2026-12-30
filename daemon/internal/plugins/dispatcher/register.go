//go:build !goworker_no_dispatcher

package dispatcher

import (
	"context"
	"fmt"

	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/pluginregistry"
)

func init() {
	pluginregistry.Register(pluginregistry.Descriptor{
		Name: "orchestration",
		New:  newDispatcherPlugin,
	})
}

func newDispatcherPlugin(_ context.Context, deps pluginregistry.Dependencies) (model.Plugin, error) {
	if deps.Runtime == nil {
		return nil, fmt.Errorf("orchestration: runtime config is required")
	}
	return NewPlugin(deps.Runtime, deps.Paths), nil
}
