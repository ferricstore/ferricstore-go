package uuid

type UUID [16]byte

var NameSpaceURL UUID

func New() UUID                            { return UUID{} }
func NewString() string                    { return "" }
func NewRandom() (UUID, error)             { return UUID{}, nil }
func Must(id UUID, err error) UUID         { return id }
func NewSHA1(space UUID, data []byte) UUID { return UUID{} }
func (UUID) String() string                { return "" }
