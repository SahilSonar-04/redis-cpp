#include "utils.h"
#include "picosha2.h"
#include <chrono>
#include <sstream>
#include <iomanip>
#include <cmath>

long long current_time_ms()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::string score_to_string(double score)
{
    std::ostringstream oss;
    if (std::floor(score) == score)
        oss << std::fixed << std::setprecision(0) << score;
    else
        oss << std::setprecision(17) << score;
    return oss.str();
}

std::string sha256(const std::string& input)
{
    return picosha2::hash256_hex_string(input);
}

std::string to_upper(const std::string& s)
{
    std::string result = s;
    for (char& c : result)
        c = std::toupper((unsigned char)c);
    return result;
}