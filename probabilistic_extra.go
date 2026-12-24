package ferricstore

import (
	"context"
	"errors"
)

// MAdd is [BloomFilterStore.Add] for up to 10,000 values, with one answer for
// each.
//
//	isNew, err := client.Bloom().MAdd(ctx, "used-coupons", "XMAS-1", "XMAS-2")
func (s *BloomFilterStore) MAdd(ctx context.Context, key string, elements ...any) ([]bool, error) {
	if len(elements) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("BF.MADD", len(elements)); err != nil {
		return nil, err
	}
	args := []any{"BF.MADD", key}
	for _, element := range elements {
		encoded, err := s.client.encode(element)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boolArrayExact(value, err, len(elements), "BF.MADD")
}

// MExists is [BloomFilterStore.Exists] for up to 10,000 values, with one answer
// for each.
//
//	used, err := client.Bloom().MExists(ctx, "used-coupons", "XMAS-1", "XMAS-2")
func (s *BloomFilterStore) MExists(ctx context.Context, key string, elements ...any) ([]bool, error) {
	if len(elements) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("BF.MEXISTS", len(elements)); err != nil {
		return nil, err
	}
	args := []any{"BF.MEXISTS", key}
	for _, element := range elements {
		encoded, err := s.client.encode(element)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boolArrayExact(value, err, len(elements), "BF.MEXISTS")
}

// Card returns how many different values were added, as an estimate. Compare it
// with the capacity to see when the filter is full.
//
//	count, err := client.Bloom().Card(ctx, "used-coupons")
func (s *BloomFilterStore) Card(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "BF.CARD", key)
	return nonNegativeInt64Response("BF.CARD", value, err)
}

// Info returns facts about a filter, such as "Capacity", "Size" and "Number of
// items inserted". A missing key is an error.
//
//	_, _ = client.Bloom().Add(ctx, "used-coupons", "XMAS-1")
//	info, err := client.Bloom().Info(ctx, "used-coupons")
//	if err != nil {
//		return err
//	}
//	fmt.Println(info["Capacity"])
func (s *BloomFilterStore) Info(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "BF.INFO", key)
	if err != nil {
		return nil, err
	}
	return probabilisticInfoResponse("BF.INFO", value, bloomInfoSchema[:])
}

// AddNX puts a value in only when it is not there, and says whether it did.
//
//	added, err := client.Cuckoo().AddNX(ctx, "names-in-use", "mira")
//	if err == nil && !added {
//		return errors.New("this name is probably taken")
//	}
func (s *CuckooFilterStore) AddNX(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CF.ADDNX", key, encoded)
	return responseBool(response, err)
}

// Del removes one copy of a value and says whether there was one. Remove only
// what you added: a value that was never added can take a similar one with it.
//
//	removed, err := client.Cuckoo().Del(ctx, "names-in-use", "mira")
func (s *CuckooFilterStore) Del(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CF.DEL", key, encoded)
	return responseBool(response, err)
}

// MExists is [CuckooFilterStore.Exists] for up to 10,000 values, with one
// answer for each.
//
//	taken, err := client.Cuckoo().MExists(ctx, "names-in-use", "mira", "tom")
func (s *CuckooFilterStore) MExists(ctx context.Context, key string, elements ...any) ([]bool, error) {
	if len(elements) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("CF.MEXISTS", len(elements)); err != nil {
		return nil, err
	}
	args := []any{"CF.MEXISTS", key}
	for _, element := range elements {
		encoded, err := s.client.encode(element)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boolArrayExact(value, err, len(elements), "CF.MEXISTS")
}

// Count returns how often a value was probably added.
//
//	copies, err := client.Cuckoo().Count(ctx, "names-in-use", "mira")
func (s *CuckooFilterStore) Count(ctx context.Context, key string, element any) (int64, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return 0, err
	}
	value, err := s.client.typedReply(ctx, "CF.COUNT", key, encoded)
	return nonNegativeInt64Response("CF.COUNT", value, err)
}

// Info returns facts about a filter, such as "Size" and "Number of items
// inserted". A missing key is an error.
//
//	_, _ = client.Cuckoo().Add(ctx, "names-in-use", "mira")
//	info, err := client.Cuckoo().Info(ctx, "names-in-use")
func (s *CuckooFilterStore) Info(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "CF.INFO", key)
	if err != nil {
		return nil, err
	}
	return probabilisticInfoResponse("CF.INFO", value, cuckooInfoSchema[:])
}

// InitByProb creates a sketch for the accuracy you want: errorRate is the
// largest error as a part of all counts together, and probability is how often
// an estimate may be worse than that. With 0.001 and 0.01, after a million
// events 99 of 100 estimates are at most 1,000 too high. A key that exists is
// an error.
//
//	_, err := client.CountMinSketch().InitByProb(ctx, "views:today", 0.001, 0.01)
func (s *CountMinSketchStore) InitByProb(ctx context.Context, key string, errorRate, probability float64) (bool, error) {
	if err := validatePositiveFinite("CMS.INITBYPROB", "error", errorRate); err != nil {
		return false, err
	}
	if err := validateUnitInterval("CMS.INITBYPROB", "probability", probability, true); err != nil {
		return false, err
	}
	if err := validateCMSProbabilityV080(errorRate, probability); err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CMS.INITBYPROB", key, floatArg(errorRate), floatArg(probability))
	return responseOK(response, err)
}

// CMSIncrement is a value and how much to add to its count.
type CMSIncrement struct {
	// Item is the value that occurred.
	Item any
	// Count is how often it occurred since the last call.
	Count int64
}

// IncrByMany counts several values in one call and returns their new estimates.
//
//	_, _ = client.CountMinSketch().InitByProb(ctx, "views:today", 0.001, 0.01)
//	estimates, err := client.CountMinSketch().IncrByMany(ctx, "views:today",
//		ferricstore.CMSIncrement{Item: "/pricing", Count: 12},
//		ferricstore.CMSIncrement{Item: "/docs", Count: 40})
func (s *CountMinSketchStore) IncrByMany(ctx context.Context, key string, increments ...CMSIncrement) ([]int64, error) {
	if len(increments) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("CMS.INCRBY", len(increments)); err != nil {
		return nil, err
	}
	for _, increment := range increments {
		if err := validatePositiveInt64("CMS.INCRBY", "count", increment.Count); err != nil {
			return nil, err
		}
	}
	args := []any{"CMS.INCRBY", key}
	for _, increment := range increments {
		encoded, err := s.client.encode(increment.Item)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded, increment.Count)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeIntArrayExact(value, err, len(increments), "CMS.INCRBY")
}

// Query returns the estimated count of each value, 0 for one that was never
// seen.
//
//	_, _ = client.CountMinSketch().InitByProb(ctx, "views:today", 0.001, 0.01)
//	counts, err := client.CountMinSketch().Query(ctx, "views:today", "/pricing", "/docs")
func (s *CountMinSketchStore) Query(ctx context.Context, key string, items ...any) ([]int64, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("CMS.QUERY", len(items)); err != nil {
		return nil, err
	}
	args := []any{"CMS.QUERY", key}
	for _, item := range items {
		encoded, err := s.client.encode(item)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeIntArrayExact(value, err, len(items), "CMS.QUERY")
}

// CMSMergeOptions names the sketches that [CountMinSketchStore.Merge] adds up.
//
//	twoDays := ferricstore.CMSMergeOptions{
//		Sources: []string{"{views}:monday", "{views}:tuesday"},
//	}
//	_ = twoDays
type CMSMergeOptions struct {
	// Sources are the sketches to add up, at most 128. They must all have the
	// width and depth of the destination.
	Sources []string
	// Weights multiply the counts of each source, in the order of Sources;
	// leave it empty to count each once.
	Weights []int64
}

// Merge adds up several sketches into destination, for a week from its days.
// destination must exist with the same size, and all keys must share a hash
// slot.
//
//	sketches := client.CountMinSketch()
//	for _, key := range []string{"{views}:monday", "{views}:tuesday", "{views}:both"} {
//		if _, err := sketches.InitByDim(ctx, key, 2_000, 7); err != nil {
//			return err
//		}
//	}
//	_, err := sketches.Merge(ctx, "{views}:both", ferricstore.CMSMergeOptions{
//		Sources: []string{"{views}:monday", "{views}:tuesday"},
//	})
func (s *CountMinSketchStore) Merge(ctx context.Context, destination string, opt CMSMergeOptions) (bool, error) {
	if len(opt.Sources) == 0 {
		return false, errors.New("CMS.MERGE requires at least one source")
	}
	if len(opt.Weights) != 0 && len(opt.Weights) != len(opt.Sources) {
		return false, errors.New("CMS.MERGE requires one weight per source")
	}
	if err := validateCMSMergeSourceCountV080(len(opt.Sources)); err != nil {
		return false, err
	}
	args := []any{"CMS.MERGE", destination, len(opt.Sources)}
	for _, source := range opt.Sources {
		args = append(args, source)
	}
	if len(opt.Weights) > 0 {
		args = append(args, "WEIGHTS")
		for _, weight := range opt.Weights {
			args = append(args, weight)
		}
	}
	response, err := s.client.typedReply(ctx, args...)
	return responseOK(response, err)
}

// Info returns the "width", "depth" and total "count" of a sketch. A missing
// key is an error.
//
//	_, _ = client.CountMinSketch().InitByDim(ctx, "views:today", 2_000, 7)
//	info, err := client.CountMinSketch().Info(ctx, "views:today")
func (s *CountMinSketchStore) Info(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "CMS.INFO", key)
	if err != nil {
		return nil, err
	}
	return probabilisticInfoResponse("CMS.INFO", value, cmsInfoSchema[:])
}

// TopKReserveOptions sets the size of the table behind a [TopKStore], for more
// accuracy than the default. Width times Depth is at most 1,048,576.
//
//	width, depth := int64(2_000), int64(7)
//	_, err := client.TopK().ReserveWithOptions(ctx, "searches", 100,
//		ferricstore.TopKReserveOptions{Width: &width, Depth: &depth})
type TopKReserveOptions struct {
	// Width is the number of counters in each row. The default of 8 suits a
	// very short list; use some thousands for many different values.
	Width *int64
	// Depth is the number of rows. The default is 7.
	Depth *int64
}

// ReserveWithOptions is [TopKStore.Reserve] with your own table size.
//
//	width, depth := int64(5_000), int64(7)
//	_, err := client.TopK().ReserveWithOptions(ctx, "busiest-customers", 50,
//		ferricstore.TopKReserveOptions{Width: &width, Depth: &depth})
//
// Give Width and Depth together or not at all.
func (s *TopKStore) ReserveWithOptions(ctx context.Context, key string, k int64, opt TopKReserveOptions) (bool, error) {
	if err := validatePositiveInt64("TOPK.RESERVE", "k", k); err != nil {
		return false, err
	}
	if (opt.Width == nil) != (opt.Depth == nil) {
		return false, errors.New("TOPK.RESERVE custom width and depth must be provided together")
	}
	if opt.Width != nil {
		if err := validatePositiveInt64("TOPK.RESERVE", "width", *opt.Width); err != nil {
			return false, err
		}
		if err := validatePositiveInt64("TOPK.RESERVE", "depth", *opt.Depth); err != nil {
			return false, err
		}
	}
	width, depth := int64(8), int64(7)
	if opt.Width != nil {
		width, depth = *opt.Width, *opt.Depth
	}
	if err := validateTopKReserveV080(k, width, depth); err != nil {
		return false, err
	}
	argumentCapacity := 3
	if opt.Width != nil {
		argumentCapacity = 5
	}
	args := make([]any, 0, argumentCapacity)
	args = append(args, "TOPK.RESERVE", key, k)
	if opt.Width != nil {
		args = append(args, *opt.Width, *opt.Depth)
	}
	response, err := s.client.typedReply(ctx, args...)
	return responseOK(response, err)
}

// TopKIncrement is a value and how much to add to its count.
type TopKIncrement struct {
	// Item is the value, at most 252 bytes long.
	Item any
	// Count is how often it occurred since the last call.
	Count int64
}

// IncrBy counts values that occurred several times, and returns for each the
// value it pushed out of the list, or nil.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	dropped, err := client.TopK().IncrBy(ctx, "searches",
//		ferricstore.TopKIncrement{Item: "lamp", Count: 250})
func (s *TopKStore) IncrBy(ctx context.Context, key string, increments ...TopKIncrement) ([]any, error) {
	if len(increments) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TOPK.INCRBY", len(increments)); err != nil {
		return nil, err
	}
	for _, increment := range increments {
		if err := validatePositiveInt64("TOPK.INCRBY", "count", increment.Count); err != nil {
			return nil, err
		}
	}
	args := make([]any, 0, 2+2*len(increments))
	args = append(args, "TOPK.INCRBY", key)
	for _, increment := range increments {
		encoded, err := s.client.encodeWithByteLimit("TOPK.INCRBY", "element", increment.Item, maxTopKElementBytesV080)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded, increment.Count)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArrayExact(s.client.codec, value, err, len(increments), "TOPK.INCRBY")
}

// Query says for each value whether it is in the list now.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	isTop, err := client.TopK().Query(ctx, "searches", "lamp")
func (s *TopKStore) Query(ctx context.Context, key string, items ...any) ([]bool, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TOPK.QUERY", len(items)); err != nil {
		return nil, err
	}
	args := make([]any, 0, 2+len(items))
	args = append(args, "TOPK.QUERY", key)
	for _, item := range items {
		encoded, err := s.client.encodeWithByteLimit("TOPK.QUERY", "element", item, maxTopKElementBytesV080)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boolArrayExact(value, err, len(items), "TOPK.QUERY")
}

// List returns the most frequent values, the most frequent first.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	best, err := client.TopK().List(ctx, "searches")
func (s *TopKStore) List(ctx context.Context, key string) ([]any, error) {
	value, err := s.client.typedReply(ctx, "TOPK.LIST", key)
	return decodeTopKList(s.client.codec, value, err)
}

// ListWithCount returns the most frequent values with their estimated counts.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	_, _ = client.TopK().Add(ctx, "searches", "lamp", "desk", "lamp")
//	best, err := client.TopK().ListWithCount(ctx, "searches")
//	if err != nil {
//		return err
//	}
//	for _, entry := range best {
//		fmt.Printf("%s: %d\n", entry.Item, entry.Count)
//	}
func (s *TopKStore) ListWithCount(ctx context.Context, key string) ([]TopKEntry, error) {
	value, err := s.client.typedReply(ctx, "TOPK.LIST", key, "WITHCOUNT")
	return decodeTopKListWithCount(s.client.codec, value, err)
}

// Count returns the estimated count of each value, also of one that is not in
// the list.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	counts, err := client.TopK().Count(ctx, "searches", "lamp")
func (s *TopKStore) Count(ctx context.Context, key string, items ...any) ([]int64, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TOPK.COUNT", len(items)); err != nil {
		return nil, err
	}
	args := make([]any, 0, 2+len(items))
	args = append(args, "TOPK.COUNT", key)
	for _, item := range items {
		encoded, err := s.client.encodeWithByteLimit("TOPK.COUNT", "element", item, maxTopKElementBytesV080)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeIntArrayExact(value, err, len(items), "TOPK.COUNT")
}

// Info returns "k", "width" and "depth". A missing key is an error.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	info, err := client.TopK().Info(ctx, "searches")
func (s *TopKStore) Info(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "TOPK.INFO", key)
	if err != nil {
		return nil, err
	}
	return probabilisticInfoResponse("TOPK.INFO", value, topKInfoSchema[:])
}

// Reset forgets all numbers and keeps the compression, to start a new period.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, err := client.TDigest().Reset(ctx, "latency:checkout")
func (s *TDigestStore) Reset(ctx context.Context, key string) (bool, error) {
	response, err := s.client.typedReply(ctx, "TDIGEST.RESET", key)
	return responseOK(response, err)
}

// Quantile returns the number below which the given part of all numbers lies:
// 0.5 is the median and 0.99 the 99th percentile. An empty digest gives NaN.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	estimates, err := client.TDigest().Quantile(ctx, "latency:checkout", 0.5, 0.99)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("median %.0f ms, p99 %.0f ms\n", estimates[0], estimates[1])
func (s *TDigestStore) Quantile(ctx context.Context, key string, quantiles ...float64) ([]float64, error) {
	return s.tdigestFloatQuery(ctx, "TDIGEST.QUANTILE", key, quantiles...)
}

// CDF is the reverse of [TDigestStore.Quantile]: it returns which part of the
// numbers lies at or below each value, 0 to 1. Use it for "how many requests
// kept the promise of 200 ms?".
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	parts, err := client.TDigest().CDF(ctx, "latency:checkout", 200)
func (s *TDigestStore) CDF(ctx context.Context, key string, values ...float64) ([]float64, error) {
	return s.tdigestFloatQuery(ctx, "TDIGEST.CDF", key, values...)
}

// Rank returns about how many numbers are smaller than each value; -1 when the
// value is below all of them, and the total count when it is above.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	ranks, err := client.TDigest().Rank(ctx, "latency:checkout", 200)
func (s *TDigestStore) Rank(ctx context.Context, key string, values ...float64) ([]int64, error) {
	return s.tdigestIntQuery(ctx, "TDIGEST.RANK", key, values...)
}

// RevRank returns about how many numbers are larger than each value; -1 when
// the value is above all of them, and the total count when it is below.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	ranks, err := client.TDigest().RevRank(ctx, "latency:checkout", 200)
func (s *TDigestStore) RevRank(ctx context.Context, key string, values ...float64) ([]int64, error) {
	return s.tdigestIntQuery(ctx, "TDIGEST.REVRANK", key, values...)
}

// ByRank returns the number at each rank, 0 for the smallest.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	values, err := client.TDigest().ByRank(ctx, "latency:checkout", 0, 1)
func (s *TDigestStore) ByRank(ctx context.Context, key string, ranks ...int64) ([]float64, error) {
	if len(ranks) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TDIGEST.BYRANK", len(ranks)); err != nil {
		return nil, err
	}
	args := []any{"TDIGEST.BYRANK", key}
	for _, rank := range ranks {
		args = append(args, rank)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonFiniteFloatArrayExact(value, err, len(ranks), "TDIGEST.BYRANK")
}

// ByRevRank returns the number at each rank counted from the top, 0 for the
// largest: the three slowest requests are 0, 1 and 2.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	slowest, err := client.TDigest().ByRevRank(ctx, "latency:checkout", 0, 1, 2)
func (s *TDigestStore) ByRevRank(ctx context.Context, key string, ranks ...int64) ([]float64, error) {
	if len(ranks) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TDIGEST.BYREVRANK", len(ranks)); err != nil {
		return nil, err
	}
	args := []any{"TDIGEST.BYREVRANK", key}
	for _, rank := range ranks {
		args = append(args, rank)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonFiniteFloatArrayExact(value, err, len(ranks), "TDIGEST.BYREVRANK")
}

// TrimmedMean returns the average of the numbers between two quantiles, which
// leaves out extremes. low must be smaller than high, both from 0 to 1.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, _ = client.TDigest().Add(ctx, "latency:checkout", 12, 15, 11, 240)
//	typical, err := client.TDigest().TrimmedMean(ctx, "latency:checkout", 0.05, 0.95)
func (s *TDigestStore) TrimmedMean(ctx context.Context, key string, low, high float64) (float64, error) {
	if err := validateQuantiles("TDIGEST.TRIMMED_MEAN", []float64{low, high}); err != nil {
		return 0, err
	}
	if low >= high {
		return 0, errors.New("TDIGEST.TRIMMED_MEAN low quantile must be less than high quantile")
	}
	value, err := s.client.typedReply(ctx, "TDIGEST.TRIMMED_MEAN", key, floatArg(low), floatArg(high))
	return tdigestFiniteOrNaNResponse(value, err, "TDIGEST.TRIMMED_MEAN")
}

// Min returns the smallest number, exactly. An empty digest gives NaN.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	fastest, err := client.TDigest().Min(ctx, "latency:checkout")
func (s *TDigestStore) Min(ctx context.Context, key string) (float64, error) {
	value, err := s.client.typedReply(ctx, "TDIGEST.MIN", key)
	return tdigestFiniteOrNaNResponse(value, err, "TDIGEST.MIN")
}

// Max returns the largest number, exactly. An empty digest gives NaN.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	slowest, err := client.TDigest().Max(ctx, "latency:checkout")
func (s *TDigestStore) Max(ctx context.Context, key string) (float64, error) {
	value, err := s.client.typedReply(ctx, "TDIGEST.MAX", key)
	return tdigestFiniteOrNaNResponse(value, err, "TDIGEST.MAX")
}

// Info returns facts about a digest, such as "Compression" and "Memory usage".
// A missing key is an error.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	info, err := client.TDigest().Info(ctx, "latency:checkout")
func (s *TDigestStore) Info(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "TDIGEST.INFO", key)
	if err != nil {
		return nil, err
	}
	return probabilisticInfoResponse("TDIGEST.INFO", value, tDigestInfoSchema[:])
}

// TDigestMergeOptions says what [TDigestStore.Merge] combines.
//
//	hour := ferricstore.TDigestMergeOptions{
//		Sources:  []string{"{latency}:server-1", "{latency}:server-2"},
//		Override: true,
//	}
//	_ = hour
type TDigestMergeOptions struct {
	// Sources are the digests to combine, at most 10,000.
	Sources []string
	// Compression is that of the result, 1 to 1,000; nil takes the largest of
	// the sources.
	Compression *int64
	// Override replaces the destination; without it the sources are added to
	// what it holds.
	Override bool
}

// Merge combines several digests into destination, for one percentile over all
// servers. All keys must share a hash slot.
//
//	digests := client.TDigest()
//	for _, key := range []string{"{latency}:server-1", "{latency}:server-2"} {
//		if _, err := digests.Create(ctx, key, nil); err != nil {
//			return err
//		}
//	}
//	_, err := digests.Merge(ctx, "{latency}:all", ferricstore.TDigestMergeOptions{
//		Sources: []string{"{latency}:server-1", "{latency}:server-2"},
//	})
func (s *TDigestStore) Merge(ctx context.Context, destination string, opt TDigestMergeOptions) (bool, error) {
	if len(opt.Sources) == 0 {
		return false, errors.New("TDIGEST.MERGE requires at least one source")
	}
	if err := validateTDigestMergeSourceCountV080(len(opt.Sources)); err != nil {
		return false, err
	}
	if opt.Compression != nil {
		if err := validatePositiveInt64("TDIGEST.MERGE", "compression", *opt.Compression); err != nil {
			return false, err
		}
		if err := validateTDigestCompressionV080("TDIGEST.MERGE", *opt.Compression); err != nil {
			return false, err
		}
	}
	args := []any{"TDIGEST.MERGE", destination, len(opt.Sources)}
	for _, source := range opt.Sources {
		args = append(args, source)
	}
	appendInt64Ptr(&args, "COMPRESSION", opt.Compression)
	if opt.Override {
		args = append(args, "OVERRIDE")
	}
	response, err := s.client.typedReply(ctx, args...)
	return responseOK(response, err)
}

func (s *TDigestStore) tdigestFloatQuery(ctx context.Context, command, key string, values ...float64) ([]float64, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch(command, len(values)); err != nil {
		return nil, err
	}
	if command == "TDIGEST.QUANTILE" {
		if err := validateQuantiles(command, values); err != nil {
			return nil, err
		}
	} else if err := validateFiniteValues(command, values); err != nil {
		return nil, err
	}
	args := []any{command, key}
	for _, value := range values {
		args = append(args, floatArg(value))
	}
	value, err := s.client.typedReply(ctx, args...)
	return tdigestFloatArray(value, err, len(values), command, command == "TDIGEST.CDF")
}

func (s *TDigestStore) tdigestIntQuery(ctx context.Context, command, key string, values ...float64) ([]int64, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch(command, len(values)); err != nil {
		return nil, err
	}
	if err := validateFiniteValues(command, values); err != nil {
		return nil, err
	}
	args := []any{command, key}
	for _, value := range values {
		args = append(args, floatArg(value))
	}
	response, err := s.client.typedReply(ctx, args...)
	return tdigestRankArray(response, err, len(values), command)
}
