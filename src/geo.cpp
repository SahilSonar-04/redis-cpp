#include "geo.h"
#include <cmath>
#include <sstream>
#include <iomanip>

static uint64_t spread_int32_to_int64(uint32_t v)
{
    uint64_t result = v;
    result = (result | (result << 16)) & 0x0000FFFF0000FFFFULL;
    result = (result | (result <<  8)) & 0x00FF00FF00FF00FFULL;
    result = (result | (result <<  4)) & 0x0F0F0F0F0F0F0F0FULL;
    result = (result | (result <<  2)) & 0x3333333333333333ULL;
    result = (result | (result <<  1)) & 0x5555555555555555ULL;
    return result;
}

static uint64_t interleave(uint32_t x, uint32_t y)
{
    return spread_int32_to_int64(x) | (spread_int32_to_int64(y) << 1);
}

uint64_t geo_encode(double latitude, double longitude)
{
    double norm_lat = std::pow(2, 26) * (latitude  - MIN_LATITUDE)  / LATITUDE_RANGE;
    double norm_lon = std::pow(2, 26) * (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE;
    return interleave(
        static_cast<uint32_t>(norm_lat),
        static_cast<uint32_t>(norm_lon)
    );
}

static uint32_t compact_int64_to_int32(uint64_t v)
{
    v = v & 0x5555555555555555ULL;
    v = (v | (v >> 1)) & 0x3333333333333333ULL;
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FULL;
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FFULL;
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFFULL;
    v = (v | (v >> 16))& 0x00000000FFFFFFFFULL;
    return static_cast<uint32_t>(v);
}

Coordinates geo_decode(uint64_t geo_code)
{
    uint32_t grid_lat = compact_int64_to_int32(geo_code);
    uint32_t grid_lon = compact_int64_to_int32(geo_code >> 1);

    double lat_min = MIN_LATITUDE  + LATITUDE_RANGE  * (grid_lat / std::pow(2, 26));
    double lat_max = MIN_LATITUDE  + LATITUDE_RANGE  * ((grid_lat + 1) / std::pow(2, 26));
    double lon_min = MIN_LONGITUDE + LONGITUDE_RANGE * (grid_lon / std::pow(2, 26));
    double lon_max = MIN_LONGITUDE + LONGITUDE_RANGE * ((grid_lon + 1) / std::pow(2, 26));

    return { (lat_min + lat_max) / 2.0, (lon_min + lon_max) / 2.0 };
}

double haversine_distance(double lat1, double lon1, double lat2, double lon2)
{
    auto deg2rad = [](double d){ return d * M_PI / 180.0; };
    double dlat = deg2rad(lat2 - lat1);
    double dlon = deg2rad(lon2 - lon1);
    double a = std::sin(dlat/2)*std::sin(dlat/2)
             + std::cos(deg2rad(lat1))*std::cos(deg2rad(lat2))
             * std::sin(dlon/2)*std::sin(dlon/2);
    return EARTH_RADIUS * 2.0 * std::asin(std::sqrt(a));
}

double radius_in_meters(double radius, const std::string& unit)
{
    if (unit == "km") return radius * 1000.0;
    if (unit == "mi") return radius * 1609.34;
    if (unit == "ft") return radius * 0.3048;
    return radius; // "m"
}

std::string distance_to_string(double distance)
{
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(4) << distance;
    return oss.str();
}

std::string double_to_string(double value)
{
    std::ostringstream oss;
    oss << std::setprecision(17) << value;
    return oss.str();
}