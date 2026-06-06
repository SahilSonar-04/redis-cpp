#pragma once
#include <string>
#include <vector>

// Encoders
std::string resp_simple_string(const std::string& s);
std::string resp_bulk_string(const std::string& s);
std::string resp_null_bulk_string();
std::string resp_integer(long long value);
std::string resp_array(const std::vector<std::string>& items);
std::string resp_null_array();
std::string resp_bulk_string_array(const std::vector<std::string>& items);
std::string resp_error(const std::string& msg);

// Pub/sub response helpers
std::string resp_subscribe(const std::string& channel, int count);
std::string resp_unsubscribe(const std::string& channel, int remaining_count);
std::string resp_pubsub_message(const std::string& channel, const std::string& message);

// Parser
std::vector<std::string> parse_resp(const std::string& request);

// Socket send helper
void send_resp(int fd, const std::string& resp);