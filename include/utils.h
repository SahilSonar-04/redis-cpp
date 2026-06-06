#pragma once
#include <string>

long long current_time_ms();
std::string score_to_string(double score);
std::string sha256(const std::string& input);
std::string to_upper(const std::string& s);