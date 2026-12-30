package ferricstore

import (
	"context"
	"fmt"
)

// BitmapStore reads and writes single bits of a value. With the number of a
// user as the offset, one bit for each user answers "who was active today?" in
// a few bytes. Get it from [Client.Bitmap].
//
//	active := client.Bitmap()
//	if _, err := active.SetBit(ctx, "active:2026-12-25", 1_042, 1); err != nil {
//		return err
//	}
//	users, err := active.Count(ctx, "active:2026-12-25")
//
// The value is as long as the highest offset needs, so sparse offsets waste
// space: a bit at 4 billion takes 512 MiB. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
type BitmapStore struct{ client *Client }

// SetBit sets the bit at offset to 0 or 1 and returns the bit it had before.
// The offset goes from 0 to 4,294,967,295.
//
//	before, err := client.Bitmap().SetBit(ctx, "active:2026-12-25", 1_042, 1)
//	if err == nil && before == 0 {
//		fmt.Println("first visit today")
//	}
func (s *BitmapStore) SetBit(ctx context.Context, key string, offset int64, value int) (int64, error) {
	if err := validateBitmapOffset(offset); err != nil {
		return 0, err
	}
	if err := validateBitValue(value); err != nil {
		return 0, err
	}
	response, err := s.client.typedReply(ctx, "SETBIT", key, offset, value)
	return boundedCountResponse("SETBIT", 1, response, err)
}

// GetBit returns the bit at offset, and 0 for a missing key or an offset past
// the end.
//
//	bit, err := client.Bitmap().GetBit(ctx, "active:2026-12-25", 1_042)
func (s *BitmapStore) GetBit(ctx context.Context, key string, offset int64) (int64, error) {
	if err := validateBitmapOffset(offset); err != nil {
		return 0, err
	}
	response, err := s.client.typedReply(ctx, "GETBIT", key, offset)
	return boundedCountResponse("GETBIT", 1, response, err)
}

// Count returns how many bits are 1.
//
//	users, err := client.Bitmap().Count(ctx, "active:2026-12-25")
func (s *BitmapStore) Count(ctx context.Context, key string) (int64, error) {
	response, err := s.client.typedReply(ctx, "BITCOUNT", key)
	return nonNegativeInt64Response("BITCOUNT", response, err)
}

// HyperLogLogStore estimates how many different values were added, such as
// unique visitors, without storing them. A key takes at most 16 KiB for any
// number of values, and the estimate is typically within 1 percent. Get it from
// [Client.HyperLogLog].
//
//	visitors := client.HyperLogLog()
//	if _, err := visitors.Add(ctx, "visitors:2026-12-25", "203.0.113.9", "198.51.100.4"); err != nil {
//		return err
//	}
//	estimate, err := visitors.Count(ctx, "visitors:2026-12-25")
//
// Use a [SetStore] when you need the exact number or the values. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
type HyperLogLogStore struct{ client *Client }

// Add counts values and returns 1 when the estimate changed, and 0 otherwise.
// Adding a value again changes nothing.
//
//	changed, err := client.HyperLogLog().Add(ctx, "visitors:2026-12-25", "203.0.113.9")
func (s *HyperLogLogStore) Add(ctx context.Context, key string, elements ...any) (int64, error) {
	if len(elements) == 0 {
		return 0, fmt.Errorf("PFADD requires at least one element")
	}
	args := []any{"PFADD", key}
	for _, element := range elements {
		encoded, err := s.client.encode(element)
		if err != nil {
			return 0, err
		}
		args = append(args, encoded)
	}
	response, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("PFADD", 1, response, err)
}

// Count returns the estimated number of different values, and 0 for a missing
// key. With several keys it counts them together, so a visitor on two days
// counts once.
//
//	weekend, err := client.HyperLogLog().Count(ctx, "{visitors}:saturday", "{visitors}:sunday")
func (s *HyperLogLogStore) Count(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, fmt.Errorf("PFCOUNT requires at least one key")
	}
	args := []any{"PFCOUNT"}
	for _, key := range keys {
		args = append(args, key)
	}
	response, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response("PFCOUNT", response, err)
}

// GeoStore keeps places with their longitude and latitude and finds those near
// a point: the closest shop, or a free driver. Get it from [Client.Geo].
//
//	shops := client.Geo()
//	if _, err := shops.Add(ctx, "shops", 13.4050, 52.5200, "alexanderplatz"); err != nil {
//		return err
//	}
//	near, err := shops.Search(ctx, "shops", ferricstore.GeoSearchOptions{
//		FromLonLat: &ferricstore.GeoCoordinate{Longitude: 13.39, Latitude: 52.51},
//		ByRadius:   &ferricstore.GeoRadius{Radius: 5, Unit: "KM"},
//		Asc:        true,
//	})
//
// Longitude always comes first. Places are stored as a sorted set, so
// [SortedSetStore.Rem] removes one. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
type GeoStore struct{ client *Client }

// Add stores a place, or moves it when it exists, and returns 1 when it is new.
// The latitude must be between -85.05112878 and 85.05112878.
//
//	_, err := client.Geo().Add(ctx, "drivers:free", 13.3777, 52.5163, "driver-12")
func (s *GeoStore) Add(ctx context.Context, key string, longitude, latitude float64, member any) (int64, error) {
	if err := validateGeoCoordinate(longitude, latitude); err != nil {
		return 0, err
	}
	encoded, err := s.client.encode(member)
	if err != nil {
		return 0, err
	}
	response, err := s.client.typedReply(ctx, "GEOADD", key, longitude, latitude, encoded)
	return boundedCountResponse("GEOADD", 1, response, err)
}

// Distance returns how far two places are from each other as a float64, or nil
// when one is missing. The unit is "M", "KM", "FT" or "MI"; an empty one means
// metres.
//
//	_, _ = client.Geo().Add(ctx, "cities", 13.4050, 52.5200, "berlin")
//	_, _ = client.Geo().Add(ctx, "cities", 11.5820, 48.1351, "munich")
//	distance, err := client.Geo().Distance(ctx, "cities", "berlin", "munich", "KM")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%.0f km\n", distance) // 505 km
func (s *GeoStore) Distance(ctx context.Context, key string, member1, member2 any, unit string) (any, error) {
	if err := validateGeoUnit(unit, true); err != nil {
		return nil, err
	}
	encoded1, err := s.client.encode(member1)
	if err != nil {
		return nil, err
	}
	encoded2, err := s.client.encode(member2)
	if err != nil {
		return nil, err
	}
	args := []any{"GEODIST", key, encoded1, encoded2}
	if unit != "" {
		args = append(args, unit)
	}
	value, err := s.client.typedReply(ctx, args...)
	return geoDistanceResponse(value, err)
}

// BloomFilterStore remembers which values it has seen in very little memory.
// "No" is always right; "yes" is wrong now and then, at a rate you choose. Use
// it in front of an expensive check, such as "is this address in our 50 million
// customers?". Get it from [Client.Bloom].
//
//	seen := client.Bloom()
//	if _, err := seen.Reserve(ctx, "crawled", 0.001, 10_000_000); err != nil {
//		return err
//	}
//	isNew, err := seen.Add(ctx, "crawled", "https://example.com/a")
//	if err != nil || !isNew {
//		return err // most likely crawled before
//	}
//
// It cannot forget a value; a [CuckooFilterStore] can. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
type BloomFilterStore struct{ client *Client }

// Reserve creates a filter for about capacity values with the given rate of
// wrong answers, such as 0.001 for one in a thousand. The filter does not grow:
// past capacity it is wrong more often. A key that exists is an error, "item
// exists".
//
//	_, err := client.Bloom().Reserve(ctx, "used-coupons", 0.001, 1_000_000)
//	if err != nil && !strings.Contains(err.Error(), "item exists") {
//		return err
//	}
func (s *BloomFilterStore) Reserve(ctx context.Context, key string, errorRate float64, capacity int64) (bool, error) {
	if err := validateUnitInterval("BF.RESERVE", "error rate", errorRate, true); err != nil {
		return false, err
	}
	if err := validatePositiveInt64("BF.RESERVE", "capacity", capacity); err != nil {
		return false, err
	}
	if err := validateBloomSizingV080(errorRate, capacity); err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "BF.RESERVE", key, errorRate, capacity)
	return responseOK(response, err)
}

// Add remembers a value and returns true when it was surely not there before.
// Without [BloomFilterStore.Reserve] it creates a small filter, for 100 values
// at a rate of 0.01.
//
//	isNew, err := client.Bloom().Add(ctx, "used-coupons", "XMAS-4411")
func (s *BloomFilterStore) Add(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "BF.ADD", key, encoded)
	return responseBool(response, err)
}

// Exists says whether a value was probably added. False is certain.
//
//	used, err := client.Bloom().Exists(ctx, "used-coupons", "XMAS-4411")
//	if err == nil && !used {
//		fmt.Println("this coupon is fresh, no need to ask the database")
//	}
func (s *BloomFilterStore) Exists(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "BF.EXISTS", key, encoded)
	return responseBool(response, err)
}

// CuckooFilterStore works like a [BloomFilterStore] and can also remove a
// value. Use it when values come and go, such as the names in use now. Get it
// from [Client.Cuckoo].
//
//	inUse := client.Cuckoo()
//	if _, err := inUse.Add(ctx, "names-in-use", "mira"); err != nil {
//		return err
//	}
//	taken, err := inUse.Exists(ctx, "names-in-use", "mira") // true
//	_, err = inUse.Del(ctx, "names-in-use", "mira")
//
// Legacy command, kept for compatibility: ferricstore2 does not support it.
type CuckooFilterStore struct{ client *Client }

// Reserve creates a filter for about capacity values, at most 1,073,741,824. A
// key that exists is an error, "item exists".
//
//	_, err := client.Cuckoo().Reserve(ctx, "names-in-use", 1_000_000)
func (s *CuckooFilterStore) Reserve(ctx context.Context, key string, capacity int64) (bool, error) {
	if err := validatePositiveInt64("CF.RESERVE", "capacity", capacity); err != nil {
		return false, err
	}
	if err := validateCuckooCapacityV080(capacity); err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CF.RESERVE", key, capacity)
	return responseOK(response, err)
}

// Add puts a value in, also when it is there already: it then needs as many Del
// calls to go away. Use [CuckooFilterStore.AddNX] to avoid that. A full filter
// is an error. Without Reserve the filter has room for 1,024 values.
//
//	_, err := client.Cuckoo().Add(ctx, "names-in-use", "mira")
func (s *CuckooFilterStore) Add(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CF.ADD", key, encoded)
	return responseBool(response, err)
}

// Exists says whether a value is probably there. False is certain.
//
//	taken, err := client.Cuckoo().Exists(ctx, "names-in-use", "mira")
func (s *CuckooFilterStore) Exists(ctx context.Context, key string, element any) (bool, error) {
	encoded, err := s.client.encode(element)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CF.EXISTS", key, encoded)
	return responseBool(response, err)
}

// CountMinSketchStore estimates how often each value occurred, in a fixed space
// for any number of values. An estimate can be too high and is never too low.
// Use it to count page views for millions of URLs. Get it from
// [Client.CountMinSketch].
//
//	views := client.CountMinSketch()
//	if _, err := views.InitByProb(ctx, "views:today", 0.001, 0.01); err != nil {
//		return err
//	}
//	if _, err := views.IncrBy(ctx, "views:today", "/pricing", 1); err != nil {
//		return err
//	}
//	counts, err := views.Query(ctx, "views:today", "/pricing")
//
// To find the most frequent values use a [TopKStore]. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
type CountMinSketchStore struct{ client *Client }

// InitByDim creates a sketch of a given size: a larger width makes errors
// smaller, a larger depth makes them rarer. [CountMinSketchStore.InitByProb]
// computes both for you. depth is at most 1,024, and width times depth at most
// 16,777,216. A key that exists is an error.
//
//	_, err := client.CountMinSketch().InitByDim(ctx, "views:today", 2_000, 7)
func (s *CountMinSketchStore) InitByDim(ctx context.Context, key string, width, depth int64) (bool, error) {
	if err := validatePositiveInt64("CMS.INITBYDIM", "width", width); err != nil {
		return false, err
	}
	if err := validatePositiveInt64("CMS.INITBYDIM", "depth", depth); err != nil {
		return false, err
	}
	if err := validateCMSDimensionsV080(width, depth); err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "CMS.INITBYDIM", key, width, depth)
	return responseOK(response, err)
}

// IncrBy adds count to one value and returns its new estimate. The sketch must
// exist.
//
//	_, _ = client.CountMinSketch().InitByProb(ctx, "views:today", 0.001, 0.01)
//	estimate, err := client.CountMinSketch().IncrBy(ctx, "views:today", "/pricing", 1)
func (s *CountMinSketchStore) IncrBy(ctx context.Context, key string, item any, count int64) (any, error) {
	if err := validatePositiveInt64("CMS.INCRBY", "count", count); err != nil {
		return nil, err
	}
	encoded, err := s.client.encode(item)
	if err != nil {
		return nil, err
	}
	value, err := s.client.typedReply(ctx, "CMS.INCRBY", key, encoded, count)
	return validateCMSIncrementResponse(value, err, 1)
}

// TopKStore keeps the k most frequent values of an endless stream: the busiest
// customers or the most searched words. Values and counts are estimates. Get it
// from [Client.TopK].
//
//	searches := client.TopK()
//	if _, err := searches.Reserve(ctx, "searches", 10); err != nil {
//		return err
//	}
//	if _, err := searches.Add(ctx, "searches", "lamp", "desk", "lamp"); err != nil {
//		return err
//	}
//	best, err := searches.ListWithCount(ctx, "searches")
//
// Legacy command, kept for compatibility: ferricstore2 does not support it.
type TopKStore struct{ client *Client }

// Reserve creates a list of the k most frequent values, k at most 100,000. A
// key that exists is an error. More accuracy needs more space: see
// [TopKStore.ReserveWithOptions].
//
//	_, err := client.TopK().Reserve(ctx, "searches", 10)
func (s *TopKStore) Reserve(ctx context.Context, key string, k int64) (bool, error) {
	if err := validatePositiveInt64("TOPK.RESERVE", "k", k); err != nil {
		return false, err
	}
	if err := validateTopKReserveV080(k, 8, 7); err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "TOPK.RESERVE", key, k)
	return responseOK(response, err)
}

// Add counts each value once. It returns one entry for each: the value that
// dropped out of the list because of it, or nil. A value is at most 252 bytes
// long.
//
//	_, _ = client.TopK().Reserve(ctx, "searches", 10)
//	dropped, err := client.TopK().Add(ctx, "searches", "lamp", "desk")
func (s *TopKStore) Add(ctx context.Context, key string, items ...any) ([]any, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if err := validateProbabilisticBatch("TOPK.ADD", len(items)); err != nil {
		return nil, err
	}
	args := make([]any, 0, 2+len(items))
	args = append(args, "TOPK.ADD", key)
	for _, item := range items {
		encoded, err := s.client.encodeWithByteLimit("TOPK.ADD", "element", item, maxTopKElementBytesV080)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArrayExact(s.client.codec, value, err, len(items), "TOPK.ADD")
}

// TDigestStore estimates percentiles of many numbers in little space: "99
// percent of the requests took less than how long?". It is most accurate at
// both ends. Get it from [Client.TDigest].
//
//	times := client.TDigest()
//	if _, err := times.Create(ctx, "latency:checkout", nil); err != nil {
//		return err
//	}
//	if _, err := times.Add(ctx, "latency:checkout", 12, 15, 11, 240); err != nil {
//		return err
//	}
//	estimates, err := times.Quantile(ctx, "latency:checkout", 0.5, 0.99)
//
// Legacy command, kept for compatibility: ferricstore2 does not support it.
type TDigestStore struct{ client *Client }

// Create makes an empty digest. compression trades space for accuracy, from 1
// to 1,000; nil means 100. A key that exists is an error.
//
//	_, err := client.TDigest().Create(ctx, "latency:checkout", nil)
func (s *TDigestStore) Create(ctx context.Context, key string, compression *int64) (bool, error) {
	if compression != nil {
		if err := validatePositiveInt64("TDIGEST.CREATE", "compression", *compression); err != nil {
			return false, err
		}
		if err := validateTDigestCompressionV080("TDIGEST.CREATE", *compression); err != nil {
			return false, err
		}
	}
	args := []any{"TDIGEST.CREATE", key}
	appendInt64Ptr(&args, "COMPRESSION", compression)
	response, err := s.client.typedReply(ctx, args...)
	return responseOK(response, err)
}

// Add records numbers. The digest must exist.
//
//	_, _ = client.TDigest().Create(ctx, "latency:checkout", nil)
//	_, err := client.TDigest().Add(ctx, "latency:checkout", 12.5, 18.1)
func (s *TDigestStore) Add(ctx context.Context, key string, values ...float64) (bool, error) {
	if len(values) == 0 {
		return false, fmt.Errorf("TDIGEST.ADD requires at least one value")
	}
	if err := validateProbabilisticBatch("TDIGEST.ADD", len(values)); err != nil {
		return false, err
	}
	if err := validateFiniteValues("TDIGEST.ADD", values); err != nil {
		return false, err
	}
	args := []any{"TDIGEST.ADD", key}
	for _, value := range values {
		args = append(args, value)
	}
	response, err := s.client.typedReply(ctx, args...)
	return responseOK(response, err)
}
