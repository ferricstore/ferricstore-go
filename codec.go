package ferricstore

import (
	"encoding/json"
	"fmt"
	"reflect"
)

// Codec turns the values of a program into bytes for the server, and back.
// Write one to use another format, such as Protocol Buffers, or to encrypt and
// compress; [RawCodec], [StringCodec] and [JSONCodec] come with the package.
//
//	type hexCodec struct{}
//
//	func (hexCodec) Encode(value any) (any, error) {
//		return fmt.Sprintf("%x", value), nil
//	}
//
//	func (hexCodec) Decode(value any) (any, error) {
//		var decoded []byte
//		_, err := fmt.Sscanf(string(value.([]byte)), "%x", &decoded)
//		return decoded, err
//	}
//
// Install it with [WithCodec]. A client calls it from one goroutine at a time,
// but two clients, or your own code, may overlap; [WithConcurrentCodec] drops
// even the protection inside one client.
type Codec interface {
	// Encode returns the form of value to store, a string or a []byte. An error
	// stops the command before it is sent.
	Encode(value any) (any, error)
	// Decode turns stored bytes back into a value. A missing value does not
	// reach it: the client returns nil itself.
	Decode(value any) (any, error)
}

// RawCodec stores strings and bytes unchanged and returns []byte. It is the
// default. It does not accept maps, structs or numbers: the server answers
// "invalid key-value batch" or a similar error, and [JSONCodec] is then the one
// to use.
type RawCodec struct{}

// Encode returns value unchanged.
//
//	encoded, _ := ferricstore.RawCodec{}.Encode([]byte("%PDF-1.7"))
//	fmt.Printf("%s\n", encoded) // %PDF-1.7
func (RawCodec) Encode(value any) (any, error) {
	return value, nil
}

// Decode returns value unchanged, which is a []byte for data from the server.
//
//	value, _ := ferricstore.RawCodec{}.Decode([]byte("paid"))
//	fmt.Println(string(value.([]byte))) // paid
func (RawCodec) Decode(value any) (any, error) {
	return value, nil
}

// StringCodec stores text and returns string instead of []byte. It takes a
// []byte as the text it holds. Any other type is written as [fmt.Sprint] prints
// it, so a number comes back as its digits.
type StringCodec struct{}

// Encode returns value as text, and nil for nil.
//
//	encoded, _ := ferricstore.StringCodec{}.Encode(42)
//	fmt.Println(encoded) // 42
func (StringCodec) Encode(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	if bytes, ok := byteText(value); ok {
		return string(bytes), nil
	}
	return fmt.Sprint(value), nil
}

// byteText returns the bytes of a []byte, or of a type made from one such as
// [json.RawMessage], unless the type says itself how it is printed.
func byteText(value any) ([]byte, bool) {
	switch typed := value.(type) {
	case []byte:
		return typed, true
	case error, fmt.Stringer, fmt.Formatter:
		return nil, false
	}
	reflected := reflect.ValueOf(value)
	if reflected.Kind() != reflect.Slice || reflected.Type().Elem().Kind() != reflect.Uint8 {
		return nil, false
	}
	return reflected.Bytes(), true
}

// Decode returns stored bytes as a string.
//
//	value, _ := ferricstore.StringCodec{}.Decode([]byte("paid"))
//	fmt.Println(value.(string)) // paid
func (StringCodec) Decode(value any) (any, error) {
	return asString(value), nil
}

// JSONCodec stores values as JSON, so that payloads can be maps, slices and
// structs, and other languages can read them. It is the usual choice for Flows.
//
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//
// A value comes back as a general JSON type: objects as map[string]any, arrays
// as []any, and every number as float64. A whole number above 2^53 loses digits
// that way, so send such an ID as a string.
type JSONCodec struct{}

// Encode returns value as JSON, with the rules of [encoding/json.Marshal]: only
// exported struct fields, under their json tags.
//
//	type Order struct {
//		ID    string `json:"id"`
//		Cents int64  `json:"cents"`
//	}
//	encoded, err := ferricstore.JSONCodec{}.Encode(Order{ID: "1001", Cents: 4_200})
//	fmt.Printf("%s %v\n", encoded, err) // {"id":"1001","cents":4200} <nil>
func (JSONCodec) Encode(value any) (any, error) {
	return json.Marshal(value)
}

// Decode reads JSON into a map[string]any, []any, string, float64, bool or nil.
// Data that is not JSON, for example written by a client with another codec, is
// an error.
//
//	value, err := ferricstore.JSONCodec{}.Decode([]byte(`{"id":"1001"}`))
//	if err != nil {
//		return err
//	}
//	fmt.Println(value.(map[string]any)["id"]) // 1001
func (JSONCodec) Decode(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	var decoded any
	if err := json.Unmarshal(asBytes(value), &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}
