package broker

import "log/slog"

type Option func(*Broker)

func WithAddress(address string) Option {
	return func(b *Broker) {
		b.address = address
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(b *Broker) {
		b.logger = logger
	}
}
