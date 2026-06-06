#pragma once
#include <cstdint>
#include <string>
#include "store.h"

constexpr double MIN_LATITUDE   = -85.05112878;
constexpr double MAX_LATITUDE   =  85.05112878;
constexpr double MIN_LONGITUDE  = -180.0;
constexpr double MAX_LONGITUDE  =  180.0;
constexpr double LATITUDE_RANGE = MAX_LATITUDE  - MIN_LATITUDE;
constexpr double LONGITUDE_RANGE= MAX_LONGITUDE - MIN_LONGITUDE;
constexpr double EARTH_RADIUS   = 6372797.560856;

uint64_t geo_encode(double latitude, double longitude);
Coordinates geo_decode(uint64_t geo_code);
double haversine_distance(double lat1, double lon1, double lat2, double lon2);
double radius_in_meters(double radius, const std::string& unit);
std::string distance_to_string(double distance);
std::string double_to_string(double value);