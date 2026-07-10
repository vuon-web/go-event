// Package config turns configuration into a broker.Broker via a small
// driver registry, so switching infrastructure is a config change, not a
// code change.
package config

import "time"

// Driver identifies which backend a Broker talks to.
type Driver string

const (
	DriverNATS  Driver = "nats"
	DriverKafka Driver = "kafka"
	DriverRedis Driver = "redis"
)

// Config holds the fields common to every backend, matching the shape of
// the framework's YAML config:
//
//	event:
//	  broker:
//	    driver: nats
//	    url: nats://localhost:4222
//	    username: survey
//	    password: ****
type Config struct {
	Driver Driver `yaml:"driver"`

	// URL is the broker connection string. For NATS this may be a
	// comma-separated cluster list (nats://n1:4222,nats://n2:4222,...).
	URL      string `yaml:"url"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Token    string `yaml:"token"`

	// Source identifies this service in published events' envelope
	// (Event.Source).
	Source string `yaml:"source"`

	ConnectTimeout time.Duration `yaml:"connect_timeout"`
	MaxReconnects  int           `yaml:"max_reconnects"`

	// Extra carries backend-specific options, decoded by that backend's
	// registered factory (e.g. NATS stream replicas).
	Extra map[string]any `yaml:"extra"`
}
