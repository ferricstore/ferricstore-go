package ferricstore

import (
	"context"
	"errors"
)

// Pos returns the position of each place as [longitude, latitude], as text,
// with nil for a missing one. The numbers can differ from those you stored in
// the sixth decimal.
//
//	positions, err := client.Geo().Pos(ctx, "drivers:free", "driver-12")
func (s *GeoStore) Pos(ctx context.Context, key string, members ...any) (any, error) {
	if len(members) == 0 {
		return nil, nil
	}
	args := []any{"GEOPOS", key}
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return validateGeoPositionResponse(value, err, len(members))
}

// Hash returns the geohash of each place, a short text that maps and other
// systems understand. Places near each other often start with the same letters.
//
//	_, _ = client.Geo().Add(ctx, "cities", 13.4050, 52.5200, "berlin")
//	hashes, err := client.Geo().Hash(ctx, "cities", "berlin")
func (s *GeoStore) Hash(ctx context.Context, key string, members ...any) ([]string, error) {
	if len(members) == 0 {
		return nil, nil
	}
	args := []any{"GEOHASH", key}
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return stringArrayExact(value, err, len(members), "GEOHASH")
}

// GeoSearchOptions says where and how far [GeoStore.Search] looks. Set one of
// FromMember and FromLonLat, and one of ByRadius and ByBox.
//
//	three := 3
//	nearest := ferricstore.GeoSearchOptions{
//		FromMember: "driver-12",
//		ByRadius:   &ferricstore.GeoRadius{Radius: 2, Unit: "KM"},
//		Asc:        true,
//		Count:      &three,
//	}
//	_ = nearest
type GeoSearchOptions struct {
	// FromMember starts at a place that is stored in the same key.
	FromMember any
	// FromLonLat starts at a coordinate.
	FromLonLat *GeoCoordinate
	// ByRadius searches a circle around the start.
	ByRadius *GeoRadius
	// ByBox searches a rectangle with the start in its middle.
	ByBox *GeoBox
	// Asc returns the nearest place first. It excludes Desc.
	Asc bool
	// Desc returns the farthest place first. It excludes Asc.
	Desc bool
	// Count limits the number of results; combine it with Asc to get the
	// nearest ones.
	Count *int
	// Any returns as soon as Count places are found, which is faster and may
	// miss nearer ones. It needs Count.
	Any bool
	// WithCoord adds the position of each place to the result.
	WithCoord bool
	// WithDist adds the distance from the start, in the unit of the search.
	WithDist bool
	// WithHash adds the internal position number of each place, which few
	// programs need.
	WithHash bool
}

// GeoCoordinate is a position on the map, in degrees.
type GeoCoordinate struct {
	// Longitude is the position from west to east, -180 to 180.
	Longitude float64
	// Latitude is the position from south to north, -85.05112878 to
	// 85.05112878.
	Latitude float64
}

// GeoRadius is a circle to search in.
type GeoRadius struct {
	// Radius is the distance from the middle to the edge, in Unit.
	Radius float64
	// Unit is "M" for metres, "KM", "FT" for feet, or "MI" for miles.
	Unit string
}

// GeoBox is a rectangle to search in, such as the part of a map on a screen.
type GeoBox struct {
	// Width is the size from west to east, in Unit.
	Width float64
	// Height is the size from south to north, in Unit.
	Height float64
	// Unit is "M" for metres, "KM", "FT" for feet, or "MI" for miles.
	Unit string
}

// Search returns the places inside a circle or a rectangle, and an empty list
// when there are none. Without the With fields the result is a list of members.
// With them each result is a list: the member, then its distance, hash and
// [longitude, latitude], as far as asked for, as text.
//
//	_, _ = client.Geo().Add(ctx, "drivers:free", 13.3777, 52.5163, "driver-12")
//	three := 3
//	reply, err := client.Geo().Search(ctx, "drivers:free", ferricstore.GeoSearchOptions{
//		FromLonLat: &ferricstore.GeoCoordinate{Longitude: 13.39, Latitude: 52.51},
//		ByRadius:   &ferricstore.GeoRadius{Radius: 5, Unit: "KM"},
//		Asc:        true,
//		Count:      &three,
//		WithDist:   true,
//	})
//	if err != nil {
//		return err
//	}
//	for _, item := range reply.([]any) {
//		driver := item.([]any)
//		fmt.Printf("%s is %s km away\n", driver[0], driver[1])
//	}
func (s *GeoStore) Search(ctx context.Context, key string, opt GeoSearchOptions) (any, error) {
	args, err := s.geoSearchArgs("GEOSEARCH", key, opt)
	if err != nil {
		return nil, err
	}
	value, err := s.client.typedReply(ctx, args...)
	metadata := geoSearchMetadata{
		withDistance:    opt.WithDist,
		withHash:        opt.WithHash,
		withCoordinates: opt.WithCoord,
		ascending:       opt.Asc,
		descending:      opt.Desc,
	}
	if opt.Count != nil {
		metadata.maximumResults = *opt.Count
		metadata.limited = true
	}
	return decodeGeoSearch(s.client.codec, value, err, metadata)
}

// SearchStore writes the result of a search into destination and returns how
// many places it holds. storeDist must be false, because the server does not
// support it. Both keys must share a hash slot, and the With fields are not
// allowed.
//
//	stored, err := client.Geo().SearchStore(ctx, "{drivers}:near-station", "{drivers}:free",
//		ferricstore.GeoSearchOptions{
//			FromLonLat: &ferricstore.GeoCoordinate{Longitude: 13.3694, Latitude: 52.5251},
//			ByRadius:   &ferricstore.GeoRadius{Radius: 1, Unit: "KM"},
//		}, false)
func (s *GeoStore) SearchStore(ctx context.Context, destination, source string, opt GeoSearchOptions, storeDist bool) (int64, error) {
	if storeDist {
		return 0, errors.New("GEOSEARCHSTORE STOREDIST is unsupported by FerricStore 0.8")
	}
	args, err := s.geoSearchArgs("GEOSEARCHSTORE", destination, opt)
	if err != nil {
		return 0, err
	}
	args = append(args[:2], append([]any{source}, args[2:]...)...)
	value, err := s.client.typedReply(ctx, args...)
	stored, err := nonNegativeInt64Response("GEOSEARCHSTORE", value, err)
	if err != nil {
		return 0, err
	}
	if opt.Count != nil && stored > int64(*opt.Count) {
		return 0, errors.New("GEOSEARCHSTORE returned a count above COUNT")
	}
	return stored, nil
}

func (s *GeoStore) geoSearchArgs(command, key string, opt GeoSearchOptions) ([]any, error) {
	if boolInt(opt.FromMember != nil)+boolInt(opt.FromLonLat != nil) != 1 {
		return nil, errors.New("GEOSEARCH requires exactly one of FROMMEMBER or FROMLONLAT")
	}
	if boolInt(opt.ByRadius != nil)+boolInt(opt.ByBox != nil) != 1 {
		return nil, errors.New("GEOSEARCH requires exactly one of BYRADIUS or BYBOX")
	}
	if opt.Asc && opt.Desc {
		return nil, errors.New("GEOSEARCH ASC and DESC are mutually exclusive")
	}
	if opt.Any && opt.Count == nil {
		return nil, errors.New("GEOSEARCH ANY requires COUNT")
	}
	if command == "GEOSEARCHSTORE" && (opt.WithCoord || opt.WithDist || opt.WithHash) {
		return nil, errors.New("GEOSEARCHSTORE does not accept WITHCOORD, WITHDIST, or WITHHASH")
	}
	if opt.FromLonLat != nil {
		if err := validateGeoCoordinate(opt.FromLonLat.Longitude, opt.FromLonLat.Latitude); err != nil {
			return nil, err
		}
	}
	if opt.ByRadius != nil {
		if err := validatePositiveFinite(command, "radius", opt.ByRadius.Radius); err != nil {
			return nil, err
		}
		if err := validateGeoUnit(opt.ByRadius.Unit, false); err != nil {
			return nil, err
		}
	}
	if opt.ByBox != nil {
		if err := validatePositiveFinite(command, "box width", opt.ByBox.Width); err != nil {
			return nil, err
		}
		if err := validatePositiveFinite(command, "box height", opt.ByBox.Height); err != nil {
			return nil, err
		}
		if err := validateGeoUnit(opt.ByBox.Unit, false); err != nil {
			return nil, err
		}
	}
	if opt.Count != nil && *opt.Count <= 0 {
		return nil, errors.New("GEOSEARCH count must be positive")
	}
	args := []any{command, key}
	if opt.FromMember != nil {
		encoded, err := s.client.encode(opt.FromMember)
		if err != nil {
			return nil, err
		}
		args = append(args, "FROMMEMBER", encoded)
	}
	if opt.FromLonLat != nil {
		args = append(args, "FROMLONLAT", opt.FromLonLat.Longitude, opt.FromLonLat.Latitude)
	}
	if opt.ByRadius != nil {
		args = append(args, "BYRADIUS", opt.ByRadius.Radius, opt.ByRadius.Unit)
	}
	if opt.ByBox != nil {
		args = append(args, "BYBOX", opt.ByBox.Width, opt.ByBox.Height, opt.ByBox.Unit)
	}
	if opt.Asc {
		args = append(args, "ASC")
	}
	if opt.Desc {
		args = append(args, "DESC")
	}
	if opt.Count != nil {
		args = append(args, "COUNT", *opt.Count)
		if opt.Any {
			args = append(args, "ANY")
		}
	}
	if opt.WithCoord {
		args = append(args, "WITHCOORD")
	}
	if opt.WithDist {
		args = append(args, "WITHDIST")
	}
	if opt.WithHash {
		args = append(args, "WITHHASH")
	}
	return args, nil
}
