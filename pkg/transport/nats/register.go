package nats

import (
	"context"

	"github.com/vuon-web/go-event/pkg/broker"
	"github.com/vuon-web/go-event/pkg/config"
)

func init() {
	config.Register(config.DriverNATS, func(ctx context.Context, cfg config.Config) (broker.Broker, error) {
		return New(ctx, cfg, optionsFromExtra(cfg.Extra))
	})
}
