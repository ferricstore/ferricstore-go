package elsewhere

import (
	"github.com/ferricstore/ferricstore-go"
	"net/http"
)

const Key = "a header"

var States = []string{"a"}
var Pack string

func Choose(w ferricstore.WorkflowContext) (ferricstore.Outcome, error) { return nil, nil }
func Next(any) string                                                   { return "" }
func Handler(ferricstore.WorkflowContext) ferricstore.WorkflowHandler   { return nil }
func Headers() http.Header                                              { return nil }
func Table() map[string]string                                          { return nil }
func Request() *http.Request                                            { return nil }
func Sign(*http.Request)                                                {}
func Pay(total int, idempotencyKey string) error                        { return nil }
func Run(func())                                                        {}
func Retry(func() error) error                                          { return nil }
func Workflow() *ferricstore.Workflow                                   { return nil }
func Post(url string) error                                             { return nil }

type DB struct{}

func (DB) Exec(sql string, args ...any) (interface{ RowsAffected() (int64, error) }, error) {
	return nil, nil
}
