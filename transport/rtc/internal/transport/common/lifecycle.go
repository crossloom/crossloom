package common

import "context"

type LifecycleSession interface {
	SetShouldReconnect(fn func() bool)
	SetEndedCallback(cb func(string))
	WatchConnection(ctx context.Context)
	Reconnect(reason string)
}

// supplies the four provider-lifecycle methods every transport has to expose
// but none of them does anything with
type Lifecycle struct {
	session LifecycleSession
}

func NewLifecycle(session LifecycleSession) Lifecycle {
	return Lifecycle{session: session}
}

func (l Lifecycle) SetShouldReconnect(fn func() bool) { l.session.SetShouldReconnect(fn) }

func (l Lifecycle) SetEndedCallback(cb func(string)) { l.session.SetEndedCallback(cb) }

func (l Lifecycle) WatchConnection(ctx context.Context) { l.session.WatchConnection(ctx) }

// asks the provider to tear down and re-establish its connection
func (l Lifecycle) Reconnect(reason string) { l.session.Reconnect(reason) }
