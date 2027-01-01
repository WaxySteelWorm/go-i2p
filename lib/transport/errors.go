package transport

import "errors"

// ErrNoTransportAvailable is returned when no transports are available to use.
var ErrNoTransportAvailable = errors.New("no transports available")

// ErrConnectionPoolFull is returned when a connection pool has reached its
// maximum capacity and cannot accept new connections.
var ErrConnectionPoolFull = errors.New("connection pool full")

// ErrSessionClosed is returned when an operation is attempted on a closed session.
var ErrSessionClosed = errors.New("session is closed")

// ErrInboundFlood ends the session of a peer that stays over its inbound limit.
var ErrInboundFlood = errors.New("peer stayed over the inbound I2NP rate limit")
