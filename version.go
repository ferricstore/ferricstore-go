package ferricstore

const (
	// SDKVersion is the version of this package, as in its module tag.
	SDKVersion = "0.22.0"
	// MinimumServerVersion is retained as an exported constant for Go module API
	// compatibility; this SDK targets Rust ferricstore2 v0.2.15.
	MinimumServerVersion = "0.11.4"
	// NativeProtocolVersion is the version of the binary protocol that the
	// native transport speaks.
	NativeProtocolVersion = 1
)
