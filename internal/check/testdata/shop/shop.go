// Package shop imports everything that the code in the tests may import.
package shop

import (
	_ "bytes"
	_ "context"
	_ "crypto/rand"
	_ "database/sql"
	_ "encoding/json"
	_ "errors"
	_ "fmt"
	_ "log"
	_ "math/rand"
	_ "net/http"
	_ "net/smtp"
	_ "net/url"
	_ "os"
	_ "strings"
	_ "sync"
	_ "time"

	_ "example.com/elsewhere"
	_ "github.com/ferricstore/ferricstore-go"
	_ "github.com/go-resty/resty/v2"
	_ "github.com/google/uuid"
	_ "github.com/resend/resend-go/v2"
	_ "github.com/slack-go/slack"
	_ "github.com/stripe/stripe-go/v82"
	_ "github.com/stripe/stripe-go/v82/charge"
)
