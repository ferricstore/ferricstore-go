package ferricstore

const (
	// SDKVersion is the version of this package, as in its module tag.
	SDKVersion = "0.21.0"
	// MinimumServerVersion is the oldest FerricStore server this package works
	// with. Single features can need a newer server; their comments say so.
	MinimumServerVersion = "0.11.4"
	// NativeProtocolVersion is the version of the binary protocol that the
	// native transport speaks.
	NativeProtocolVersion = 1
)
