package pbs

import "errors"

// Use errors.Is to distinguish PBS outcomes from ordinary transport failures.
var (
	ErrActiveServerUnavailable = errors.New("PBS active server unavailable")
	ErrNotFound                = errors.New("PBS object not found")
	ErrPermission              = errors.New("PBS authentication or permission denied")
	ErrUncertain               = errors.New("PBS mutation outcome uncertain")
	ErrProtocol                = errors.New("invalid PBS response")
)
