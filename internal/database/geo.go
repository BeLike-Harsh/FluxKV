package database

import (
	"math"
)

const (
	geoStepMax      = 26
	geoLatMin       = -85.05112878
	geoLatMax       = 85.05112878
	geoLongMin      = -180.0
	geoLongMax      = 180.0
	earthRadiusInM  = 6372797.560856
)

var base32 = []byte("0123456789bcdefghjkmnpqrstuvwxyz")

// EncodeGeohash converts longitude and latitude to a 52-bit integer geohash.
func EncodeGeohash(longitude, latitude float64) uint64 {
	if longitude < geoLongMin {
		longitude = geoLongMin
	}
	if longitude > geoLongMax {
		longitude = geoLongMax
	}
	if latitude < geoLatMin {
		latitude = geoLatMin
	}
	if latitude > geoLatMax {
		latitude = geoLatMax
	}

	latOffset := (latitude - geoLatMin) / (geoLatMax - geoLatMin)
	longOffset := (longitude - geoLongMin) / (geoLongMax - geoLongMin)

	// Multiply by 2^26 to get the integer offset
	latInt := uint64(latOffset * float64(uint64(1)<<geoStepMax))
	longInt := uint64(longOffset * float64(uint64(1)<<geoStepMax))

	return interleave(longInt, latInt)
}

// DecodeGeohash converts a 52-bit integer geohash back to longitude and latitude.
func DecodeGeohash(hash uint64) (longitude, latitude float64) {
	longInt, latInt := deinterleave(hash)

	latOffset := float64(latInt) / float64(uint64(1)<<geoStepMax)
	longOffset := float64(longInt) / float64(uint64(1)<<geoStepMax)

	latitude = geoLatMin + latOffset*(geoLatMax-geoLatMin)
	longitude = geoLongMin + longOffset*(geoLongMax-geoLongMin)

	// Add half the error margin to center the point
	latErr := (geoLatMax - geoLatMin) / float64(uint64(1)<<geoStepMax) / 2
	longErr := (geoLongMax - geoLongMin) / float64(uint64(1)<<geoStepMax) / 2

	return longitude + longErr, latitude + latErr
}

func interleave(x, y uint64) uint64 {
	x = (x | (x << 16)) & 0x0000FFFF0000FFFF
	x = (x | (x << 8)) & 0x00FF00FF00FF00FF
	x = (x | (x << 4)) & 0x0F0F0F0F0F0F0F0F
	x = (x | (x << 2)) & 0x3333333333333333
	x = (x | (x << 1)) & 0x5555555555555555

	y = (y | (y << 16)) & 0x0000FFFF0000FFFF
	y = (y | (y << 8)) & 0x00FF00FF00FF00FF
	y = (y | (y << 4)) & 0x0F0F0F0F0F0F0F0F
	y = (y | (y << 2)) & 0x3333333333333333
	y = (y | (y << 1)) & 0x5555555555555555

	return x | (y << 1)
}

func deinterleave(interleaved uint64) (x, y uint64) {
	x = interleaved & 0x5555555555555555
	x = (x | (x >> 1)) & 0x3333333333333333
	x = (x | (x >> 2)) & 0x0F0F0F0F0F0F0F0F
	x = (x | (x >> 4)) & 0x00FF00FF00FF00FF
	x = (x | (x >> 8)) & 0x0000FFFF0000FFFF
	x = (x | (x >> 16)) & 0x00000000FFFFFFFF

	y = (interleaved >> 1) & 0x5555555555555555
	y = (y | (y >> 1)) & 0x3333333333333333
	y = (y | (y >> 2)) & 0x0F0F0F0F0F0F0F0F
	y = (y | (y >> 4)) & 0x00FF00FF00FF00FF
	y = (y | (y >> 8)) & 0x0000FFFF0000FFFF
	y = (y | (y >> 16)) & 0x00000000FFFFFFFF

	return x, y
}

// GeohashToBase32 converts a 52-bit geohash to an 11 character base32 string.
func GeohashToBase32(hash uint64) string {
	// Redis aligns the 52 bits to 55 bits for 11 chars
	hash <<= 3 
	var res [11]byte
	for i := 0; i < 11; i++ {
		idx := (hash >> (50 - i*5)) & 0x1f
		res[i] = base32[idx]
	}
	return string(res[:])
}

// HaversineDistance calculates the great-circle distance between two points in meters.
func HaversineDistance(lon1, lat1, lon2, lat2 float64) float64 {
	rad := math.Pi / 180.0
	lat1Rad := lat1 * rad
	lat2Rad := lat2 * rad
	lon1Rad := lon1 * rad
	lon2Rad := lon2 * rad

	dlat := lat2Rad - lat1Rad
	dlon := lon2Rad - lon1Rad

	a := math.Sin(dlat/2)*math.Sin(dlat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*math.Sin(dlon/2)*math.Sin(dlon/2)
	c := 2 * math.Asin(math.Sqrt(a))

	return earthRadiusInM * c
}
