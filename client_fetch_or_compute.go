package ferricstore

import (
	"context"
	"fmt"
)

// FetchOrCompute reads a cached value, and when it is missing lets exactly one
// caller compute it while the others wait for the result. It stops a popular
// page that just expired from being rendered a hundred times at once.
//
//	cached, err := client.FetchOrCompute(ctx, "page:home", 30_000, "")
//	if err != nil {
//		return err
//	}
//	page := cached.Value
//	if cached.Status == "compute" {
//		page = "<html>...</html>" // the slow part
//		if _, err := client.FetchOrComputeResult(ctx, "page:home", cached.OwnershipToken, page, 30_000); err != nil {
//			return err
//		}
//	}
//
// ttlMS, in milliseconds and above 0, is how long the value is kept. hint is a
// text of your choice that comes back to the caller who has to compute. That
// caller must finish with [Client.FetchOrComputeResult] or
// [Client.FetchOrComputeError], because the others wait for it. Legacy command,
// kept for compatibility: ferricstore2 does not support it.
func (c *Client) FetchOrCompute(ctx context.Context, key string, ttlMS int64, hint string) (FetchOrComputeResult, error) {
	if err := validateNativeTTLMSV080("FETCH_OR_COMPUTE", ttlMS, false); err != nil {
		return FetchOrComputeResult{}, err
	}
	args := []any{"FETCH_OR_COMPUTE", key, ttlMS}
	if hint != "" {
		args = append(args, hint)
	}
	response, err := c.typedReply(ctx, args...)
	if err != nil {
		return FetchOrComputeResult{}, err
	}
	items, ok := response.([]any)
	if !ok || len(items) < 1 {
		return FetchOrComputeResult{}, fmt.Errorf("expected fetch_or_compute response")
	}
	status, err := responseString(items[0], nil)
	if err != nil {
		return FetchOrComputeResult{}, fmt.Errorf("invalid fetch_or_compute status: %w", err)
	}
	switch status {
	case "hit":
		if len(items) != 2 {
			return FetchOrComputeResult{}, fmt.Errorf("invalid fetch_or_compute hit response length %d", len(items))
		}
		decoded, err := decodeValue(c.codec, items[1])
		return FetchOrComputeResult{Status: status, Value: decoded}, err
	case "compute":
		return fetchOrComputeMiss(items)
	default:
		return FetchOrComputeResult{}, fmt.Errorf("unsupported fetch_or_compute status %q", status)
	}
}

func fetchOrComputeMiss(items []any) (FetchOrComputeResult, error) {
	if len(items) != 3 {
		return FetchOrComputeResult{}, fmt.Errorf("invalid fetch_or_compute compute response length %d", len(items))
	}
	hint, err := responseString(items[1], nil)
	if err != nil {
		return FetchOrComputeResult{}, fmt.Errorf("invalid fetch_or_compute hint: %w", err)
	}
	token, err := fetchOrComputeToken(items[2])
	if err != nil {
		return FetchOrComputeResult{}, err
	}
	return FetchOrComputeResult{
		Status:         "compute",
		Hint:           hint,
		OwnershipToken: token,
	}, nil
}

// FetchOrComputeResult stores the value that [Client.FetchOrCompute] asked for
// and hands it to every waiting caller. ownershipToken is the one from that
// result; a wrong or old token is an error. ttlMS is how long to keep the
// value, in milliseconds and above 0.
//
//	work, err := client.FetchOrCompute(ctx, "rates:eur", 60_000, "")
//	if err != nil || work.Status == "hit" {
//		return err
//	}
//	_, err = client.FetchOrComputeResult(ctx, "rates:eur", work.OwnershipToken, "1.0843", 60_000)
func (c *Client) FetchOrComputeResult(ctx context.Context, key string, ownershipToken, value any, ttlMS int64) (bool, error) {
	if err := validateNativeTTLMSV080("FETCH_OR_COMPUTE_RESULT", ttlMS, true); err != nil {
		return false, err
	}
	token, err := fetchOrComputeToken(ownershipToken)
	if err != nil {
		return false, err
	}
	encoded, err := c.encode(value)
	if err != nil {
		return false, err
	}
	args := []any{"FETCH_OR_COMPUTE_RESULT", key, token, encoded, ttlMS}
	response, err := c.typedReply(ctx, args...)
	return responseOK(response, err)
}

// FetchOrComputeError says that computing the value failed, so that the waiting
// callers get an error with this message instead of waiting on.
//
//	work, err := client.FetchOrCompute(ctx, "rates:eur", 60_000, "")
//	if err != nil || work.Status == "hit" {
//		return err
//	}
//	_, err = client.FetchOrComputeError(ctx, "rates:eur", work.OwnershipToken, "the bank does not answer")
func (c *Client) FetchOrComputeError(ctx context.Context, key string, ownershipToken any, message string) (bool, error) {
	token, err := fetchOrComputeToken(ownershipToken)
	if err != nil {
		return false, err
	}
	args := []any{"FETCH_OR_COMPUTE_ERROR", key, token, message}
	response, err := c.typedReply(ctx, args...)
	return responseOK(response, err)
}

func fetchOrComputeToken(value any) (any, error) {
	switch token := value.(type) {
	case string:
		if token != "" {
			return token, nil
		}
	case []byte:
		if len(token) != 0 {
			return token, nil
		}
	}
	if token, ok := commandText(value); ok && token != "" {
		return token, nil
	}
	return nil, fmt.Errorf("fetch_or_compute ownership token must be a non-empty string or byte slice, got %T", value)
}
