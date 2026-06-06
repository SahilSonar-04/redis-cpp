#include <iostream>
#include <cstdlib>
#include <string>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <thread>
#include <unordered_map>
#include <vector>
#include <chrono>
#include <fstream>
#include <algorithm>
#include <unordered_set>
#include <cmath>
#include <sstream>
#include <iomanip>
#include "picosha2.h"

//GLOBALS
struct StreamEntry
{
    std::string id;
    std::vector<std::pair<std::string,std::string>> fields;
};

struct BlockedClient
{
    int fd;
    long long deadline_ms; // 0 => infinite
};

struct ZSetEntry
{
    double score;
    std::string member;
};

struct Coordinates
{
    double latitude;
    double longitude;
};

std::unordered_map<
    std::string,
    std::vector<ZSetEntry>
> zset_store;

std::unordered_map<std::string, std::string> kv_store;
std::unordered_map<std::string, long long> expiry_store;
std::unordered_map<int, long long> replica_offsets;
std::unordered_map<int, bool> authenticated_clients;

std::unordered_map<
    std::string,
    std::vector<StreamEntry>
> stream_store;

std::unordered_map<int, bool> in_transaction;

std::unordered_map<
    int,
    std::vector<std::vector<std::string>>
> transaction_queue;

std::unordered_map<
    std::string,
    std::vector<std::string>
> list_store;

std::unordered_map<
    std::string,
    std::vector<BlockedClient>
> blpop_waiters;

std::unordered_map<
    std::string,
    std::vector<int>
> channel_subscribers;

std::unordered_map<
    int,
    std::unordered_set<std::string>
> client_subscriptions;

std::unordered_map<int, bool> subscribed_mode;

std::string redis_dir;
std::string redis_dbfilename;
std::string master_host;
std::string master_replid =
    "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
const std::string empty_rdb =
    "\x52\x45\x44\x49\x53\x30\x30\x31\x31"
    "\xfa\x09\x72\x65\x64\x69\x73\x2d\x76\x65\x72"
    "\x05\x37\x2e\x32\x2e\x30"
    "\xfa\x0a\x72\x65\x64\x69\x73\x2d\x62\x69\x74\x73"
    "\xc0\x40"
    "\xfa\x05\x63\x74\x69\x6d\x65"
    "\xc2\x6d\x08\xbc\x65"
    "\xfa\x08\x75\x73\x65\x64\x2d\x6d\x65\x6d"
    "\xc2\xb0\xc4\x10\x00"
    "\xfa\x08\x61\x6f\x66\x2d\x62\x61\x73\x65"
    "\xc0\x00"
    "\xff\xf0\x6e\x3b\xfe\xc0\xff\x5a\xa2";

std::vector<int> replica_fds;
std::vector<std::string> default_user_passwords;

long long replica_offset = 0;
long long master_repl_offset = 0;
bool is_replica = false;
bool default_user_nopass = true;
int master_port = 6379;
int server_port = 6379;

//constants for GEOADD
constexpr double MIN_LATITUDE = -85.05112878;
constexpr double MAX_LATITUDE = 85.05112878;
constexpr double MIN_LONGITUDE = -180.0;
constexpr double MAX_LONGITUDE = 180.0;

constexpr double LATITUDE_RANGE = MAX_LATITUDE - MIN_LATITUDE;
constexpr double LONGITUDE_RANGE = MAX_LONGITUDE - MIN_LONGITUDE;
constexpr double EARTH_RADIUS = 6372797.560856;

//HELPERS
std::string resp_simple_string(const std::string& s)
{
    return "+" + s + "\r\n";
}

std::string resp_bulk_string(const std::string& s)
{
    return "$" + std::to_string(s.size()) +
           "\r\n" + s + "\r\n";
}

std::string resp_null_bulk_string()
{
    return "$-1\r\n";
}

std::string resp_integer(long long value)
{
    return ":" + std::to_string(value) + "\r\n";
}

std::string resp_array(const std::vector<std::string>& items)
{
    std::string result =
        "*" + std::to_string(items.size()) + "\r\n";

    for(const auto& item : items)
    {
        result += resp_bulk_string(item);
    }

    return result;
}

std::string resp_null_array()
{
    return "*-1\r\n";
}

std::string resp_bulk_string_array(const std::vector<std::string>& items)
{
    std::string response =
        "*" + std::to_string(items.size()) + "\r\n";

    for(const auto& item : items)
    {
        response += resp_bulk_string(item);
    }

    return response;
}

void send_resp(int fd, const std::string& resp)
{
    send(fd, resp.c_str(), resp.size(), 0);
}

std::string resp_error(const std::string& msg)
{
    return "-" + msg + "\r\n";
}

std::pair<long long, long long> parse_stream_id(const std::string& id)
{
    size_t dash = id.find('-');
    long long ms = std::stoll(id.substr(0, dash));
    long long seq = std::stoll(id.substr(dash + 1));
    return {ms, seq};
}

void load_rdb()
{
    if(redis_dir.empty() || redis_dbfilename.empty())
        return;

    std::string path =
        redis_dir + "/" + redis_dbfilename;

    std::ifstream file(path, std::ios::binary);

    if(!file.is_open())
        return;

    std::vector<unsigned char> data(
        (std::istreambuf_iterator<char>(file)),
        std::istreambuf_iterator<char>());

    for(size_t i = 0; i < data.size(); i++)
    {
        if(data[i] == 0xFB)
        {
            i += 3;

            while(i < data.size())
            {
                if(data[i] == 0xFF)
                    return;

                long long expiry = -1;

                if(data[i] == 0xFC)
                {
                    expiry = 0;

                    for(int b = 0; b < 8; b++)
                    {
                        expiry |=
                            ((long long)data[i + 1 + b])
                            << (8 * b);
                    }

                    i += 9;
                }
                else if(data[i] == 0xFD)
                {
                    long long seconds = 0;

                    for(int b = 0; b < 4; b++)
                    {
                        seconds |=
                            ((long long)data[i + 1 + b])
                            << (8 * b);
                    }

                    expiry = seconds * 1000;

                    i += 5;
                }

                if(data[i] != 0x00)
                {
                    i++;
                    continue;
                }

                int key_len = data[i + 1];

                std::string key(
                    data.begin() + i + 2,
                    data.begin() + i + 2 + key_len);

                int value_len =
                    data[i + 2 + key_len];

                std::string value(
                    data.begin() + i + 3 + key_len,
                    data.begin() + i + 3 + key_len + value_len);

                kv_store[key] = value;

                if(expiry != -1)
                {
                    expiry_store[key] = expiry;
                }

                i += 3 + key_len + value_len - 1;
            }
        }
    }
}

long long current_time_ms()
{
  return std::chrono::duration_cast<
             std::chrono::milliseconds>(
             std::chrono::system_clock::now()
                 .time_since_epoch())
      .count();
}

std::vector<std::string> parse_resp(const std::string &request)
{
  std::vector<std::string> parts;
  size_t pos = 0;
  while (true)
  {
    pos = request.find('$', pos);
    if (pos == std::string::npos)
      break;

    size_t len_end = request.find("\r\n", pos);
    pos = len_end + 2;
    size_t data_end = request.find("\r\n", pos);

    parts.push_back(
        request.substr(pos, data_end - pos));

    pos = data_end + 2;
  }

  return parts;
}

int compare_ids(const std::string& a, const std::string& b)
{
    auto [a_ms, a_seq] = parse_stream_id(a);
    auto [b_ms, b_seq] = parse_stream_id(b);

    if(a_ms < b_ms) return -1;
    if(a_ms > b_ms) return 1;

    if(a_seq < b_seq) return -1;
    if(a_seq > b_seq) return 1;

    return 0;
}

std::string normalize_start_id(const std::string& id)
{
    if(id == "-")
        return "0-0";

    if(id.find('-') == std::string::npos)
        return id + "-0";

    return id;
}

std::string normalize_end_id(const std::string& id)
{
    if(id == "+")
        return "999999999999-999999999999";

    if(id.find('-') == std::string::npos)
        return id + "-999999999999";

    return id;
}

std::string build_xread_response(const std::string& key, const std::string& start_id)
{
    auto it = stream_store.find(key);

    if(it == stream_store.end())
        return "";

    std::vector<StreamEntry> matches;

    for(const auto& entry : it->second)
    {
        if(compare_ids(entry.id, start_id) > 0)
            matches.push_back(entry);
    }

    if(matches.empty())
        return "";

    std::string response;

    response += "*1\r\n";
    response += "*2\r\n";
    response += resp_bulk_string(key);

    response +=
        "*" +
        std::to_string(matches.size()) +
        "\r\n";

    for(const auto& entry : matches)
    {
        response += "*2\r\n";
        response += resp_bulk_string(entry.id);

        response +=
            "*" +
            std::to_string(entry.fields.size()*2) +
            "\r\n";

        for(const auto& field : entry.fields)
        {
            response += resp_bulk_string(field.first);
            response += resp_bulk_string(field.second);
        }
    }

    return response;
}

std::string execute_command(const std::vector<std::string>& cmd, const std::string& request = "")
{
    if(cmd[0] == "SET")
    {
        std::string key = cmd[1];
        std::string value = cmd[2];

        kv_store[key] = value;

        for(int replica_fd : replica_fds)
        {
            if(!request.empty())
                send_resp(replica_fd, request);
        }

        if(!request.empty())
            master_repl_offset += request.size();

        if(cmd.size() >= 5)
        {
            std::string option = cmd[3];

            if(option == "PX" || option == "px" ||
               option == "Px" || option == "pX")
            {
                long long ttl = std::stoll(cmd[4]);
                expiry_store[key] =
                    current_time_ms() + ttl;
            }
        }

        return resp_simple_string("OK");
    }

    if(cmd[0] == "GET")
    {
        std::string key = cmd[1];

        auto exp_it = expiry_store.find(key);

        if(exp_it != expiry_store.end())
        {
            if(current_time_ms() >= exp_it->second)
            {
                kv_store.erase(key);
                expiry_store.erase(key);
            }
        }

        auto it = kv_store.find(key);

        if(it == kv_store.end())
            return resp_null_bulk_string();

        return resp_bulk_string(it->second);
    }

    if(cmd[0] == "INCR")
    {
        std::string key = cmd[1];

        auto it = kv_store.find(key);

        if(it == kv_store.end())
        {
            kv_store[key] = "1";
            return resp_integer(1);
        }

        try
        {
            long long value =
                std::stoll(it->second);

            value++;

            it->second =
                std::to_string(value);

            return resp_integer(value);
        }
        catch(...)
        {
            return resp_error(
                "ERR value is not an integer or out of range"
            );
        }
    }

    return resp_error("ERR unknown command");
}

void wake_blpop_client(
    const std::string& key,
    const std::string& value
)
{
    auto wait_it = blpop_waiters.find(key);

    if(wait_it == blpop_waiters.end() ||
       wait_it->second.empty())
    {
        return;
    }

    int client_fd =
        wait_it->second.front().fd;

    wait_it->second.erase(
        wait_it->second.begin()
    );

    std::string response =
        resp_bulk_string_array({
            key,
            value
        });

    send_resp(client_fd, response);
}

std::string resp_subscribe(
    const std::string& channel,
    int count
)
{
    std::string response;

    response += "*3\r\n";
    response += resp_bulk_string("subscribe");
    response += resp_bulk_string(channel);
    response += resp_integer(count);

    return response;
}

std::string resp_pubsub_message(
    const std::string& channel,
    const std::string& message
)
{
    std::string response;

    response += "*3\r\n";
    response += resp_bulk_string("message");
    response += resp_bulk_string(channel);
    response += resp_bulk_string(message);

    return response;
}

std::string resp_unsubscribe(
    const std::string& channel,
    int remaining_count
)
{
    std::string response;

    response += "*3\r\n";
    response += resp_bulk_string("unsubscribe");
    response += resp_bulk_string(channel);
    response += resp_integer(remaining_count);

    return response;
}

std::string score_to_string(double score)
{
    std::ostringstream oss;

    if(std::floor(score) == score)
    {
        oss << std::fixed
            << std::setprecision(0)
            << score;
    }
    else
    {
        oss << std::setprecision(17)
            << score;
    }

    return oss.str();
}

std::string sha256(const std::string& input)
{
    return picosha2::hash256_hex_string(input);
}

//helper for bitspreading for geoadd and more
uint64_t spread_int32_to_int64(uint32_t v)
{
    uint64_t result = v;

    result =
        (result | (result << 16))
        & 0x0000FFFF0000FFFFULL;

    result =
        (result | (result << 8))
        & 0x00FF00FF00FF00FFULL;

    result =
        (result | (result << 4))
        & 0x0F0F0F0F0F0F0F0FULL;

    result =
        (result | (result << 2))
        & 0x3333333333333333ULL;

    result =
        (result | (result << 1))
        & 0x5555555555555555ULL;

    return result;
}

uint64_t interleave(
    uint32_t x,
    uint32_t y)
{
    uint64_t x_spread =
        spread_int32_to_int64(x);

    uint64_t y_spread =
        spread_int32_to_int64(y);

    return x_spread | (y_spread << 1);
}

uint64_t geo_encode(
    double latitude,
    double longitude)
{
    double normalized_latitude =
        std::pow(2, 26) *
        (latitude - MIN_LATITUDE) /
        LATITUDE_RANGE;

    double normalized_longitude =
        std::pow(2, 26) *
        (longitude - MIN_LONGITUDE) /
        LONGITUDE_RANGE;

    uint32_t lat_int =
        static_cast<uint32_t>(
            normalized_latitude
        );

    uint32_t lon_int =
        static_cast<uint32_t>(
            normalized_longitude
        );

    return interleave(
        lat_int,
        lon_int
    );
}

uint32_t compact_int64_to_int32(uint64_t v)
{
    v = v & 0x5555555555555555ULL;
    v = (v | (v >> 1)) & 0x3333333333333333ULL;
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FULL;
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FFULL;
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFFULL;
    v = (v | (v >> 16)) & 0x00000000FFFFFFFFULL;

    return static_cast<uint32_t>(v);
}

Coordinates convert_grid_numbers_to_coordinates(
    uint32_t grid_latitude_number,
    uint32_t grid_longitude_number)
{
    double grid_latitude_min =
        MIN_LATITUDE +
        LATITUDE_RANGE *
        (grid_latitude_number / std::pow(2, 26));

    double grid_latitude_max =
        MIN_LATITUDE +
        LATITUDE_RANGE *
        ((grid_latitude_number + 1) / std::pow(2, 26));

    double grid_longitude_min =
        MIN_LONGITUDE +
        LONGITUDE_RANGE *
        (grid_longitude_number / std::pow(2, 26));

    double grid_longitude_max =
        MIN_LONGITUDE +
        LONGITUDE_RANGE *
        ((grid_longitude_number + 1) / std::pow(2, 26));

    Coordinates result;

    result.latitude =
        (grid_latitude_min + grid_latitude_max) / 2;

    result.longitude =
        (grid_longitude_min + grid_longitude_max) / 2;

    return result;
}

Coordinates geo_decode(uint64_t geo_code)
{
    uint64_t y = geo_code >> 1;
    uint64_t x = geo_code;

    uint32_t grid_latitude_number =
        compact_int64_to_int32(x);

    uint32_t grid_longitude_number =
        compact_int64_to_int32(y);

    return convert_grid_numbers_to_coordinates(
        grid_latitude_number,
        grid_longitude_number
    );
}

std::string double_to_string(double value)
{
    std::ostringstream oss;

    oss << std::setprecision(17)
        << value;

    return oss.str();
}

double deg2rad(double deg)
{
    return deg * M_PI / 180.0;
}

double haversine_distance(
    double lat1,
    double lon1,
    double lat2,
    double lon2)
{
    constexpr double EARTH_RADIUS =
        6372797.560856;

    double lat1_rad = deg2rad(lat1);
    double lat2_rad = deg2rad(lat2);

    double dlat =
        deg2rad(lat2 - lat1);

    double dlon =
        deg2rad(lon2 - lon1);

    double a =
        std::sin(dlat / 2.0) *
        std::sin(dlat / 2.0) +

        std::cos(lat1_rad) *
        std::cos(lat2_rad) *

        std::sin(dlon / 2.0) *
        std::sin(dlon / 2.0);

    double c =
        2.0 *
        std::asin(
            std::sqrt(a)
        );

    return EARTH_RADIUS * c;
}

std::string distance_to_string(
    double distance)
{
    std::ostringstream oss;

    oss << std::fixed
        << std::setprecision(4)
        << distance;

    return oss.str();
}

double radius_in_meters(
    double radius,
    const std::string& unit)
{
    if(unit == "m")
        return radius;

    if(unit == "km")
        return radius * 1000.0;

    if(unit == "mi")
        return radius * 1609.34;

    if(unit == "ft")
        return radius * 0.3048;

    return radius;
}

void handle_client(int client_fd)
{
    authenticated_clients[client_fd] = default_user_nopass;
    while (true)
    {
        char buffer[1024] = {0};
        ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer), 0);
        if (bytes_received <= 0) break;

        std::string request(buffer, bytes_received);

        std::vector<std::string> cmd = parse_resp(request);
        if (cmd.empty()) continue;
        
        if(!authenticated_clients[client_fd])
        {
            if(cmd[0] != "AUTH")
            {
                send_resp(
                    client_fd,
                    resp_error(
                        "NOAUTH Authentication required."
                    )
                );

                continue;
            }
        }

        auto to_upper = [](std::string s)
        {
            for(char& c : s)
                c = std::toupper((unsigned char)c);
            return s;
        };

        if(subscribed_mode[client_fd])
        {
            std::string command = to_upper(cmd[0]);

            bool allowed =
                command == "SUBSCRIBE" ||
                command == "UNSUBSCRIBE" ||
                command == "PSUBSCRIBE" ||
                command == "PUNSUBSCRIBE" ||
                command == "PING" ||
                command == "QUIT";

            if(!allowed)
            {
                std::string err =
                    "-ERR Can't execute '" +
                    std::string(cmd[0]) +
                    "': only (P|S)SUBSCRIBE / "
                    "(P|S)UNSUBSCRIBE / "
                    "PING / QUIT / RESET are allowed "
                    "in this context\r\n";

                send_resp(client_fd, err);
                continue;
            }
        }

        if(in_transaction[client_fd] &&
            cmd[0] != "EXEC" &&
            cmd[0] != "MULTI" &&
            cmd[0] != "DISCARD")
        {
            transaction_queue[client_fd].push_back(cmd);
            send_resp(client_fd, resp_simple_string("QUEUED"));
            continue;
        }

        if (cmd[0] == "PING")
        {
            if(subscribed_mode[client_fd])
            {
                std::string response;

                response += "*2\r\n";
                response += resp_bulk_string("pong");
                response += resp_bulk_string("");

                send_resp(client_fd, response);
            }
            else
            {
                send_resp(
                    client_fd,
                    resp_simple_string("PONG")
                );
            }
        }
        else if (cmd[0] == "ECHO")
        {
        std::string argument = cmd[1];
        std::string response = resp_bulk_string(argument);
        send_resp(client_fd, response);
        }
        else if(cmd[0] == "SET")
        {
            send_resp(client_fd, execute_command(cmd, request));
        }
        else if (cmd[0] == "GET")
        {
        send_resp(client_fd, execute_command(cmd));
        }
        else if (cmd[0] == "CONFIG")
        {
        if (cmd.size() >= 3 && cmd[1] == "GET")
        {
            std::string parameter = cmd[2];
            std::string value;

            if (parameter == "dir") value = redis_dir;
            else if (parameter == "dbfilename") value = redis_dbfilename;

            std::string response =
                resp_array({
                    parameter,
                    value
                });

            send_resp(client_fd, response);
        }
        }
        else if(cmd[0] == "KEYS")
        {
            if(cmd.size() >= 2 && cmd[1] == "*")
            {
                std::vector<std::string> keys;

                for(auto& pair : kv_store)
                {
                    keys.push_back(pair.first);
                }

                std::string response = resp_array(keys);
                send_resp(client_fd, response);
            }
        }
        else if(cmd[0] == "INFO")
        {
            if(cmd.size() >= 2 && cmd[1] == "replication")
            {
                std::string info;
                if(is_replica)
                {
                    info = "role:slave";
                }
                else
                {
                    info =
                    "role:master\r\n"
                    "master_replid:" + master_replid + "\r\n"
                    "master_repl_offset:" + std::to_string(master_repl_offset);
                }

                std::string response = resp_bulk_string(info);
                send_resp(client_fd, response);
            }
        }
        else if(cmd[0] == "REPLCONF")
        {
            if(cmd.size() >= 3 && cmd[1] == "ACK")
            {
                replica_offsets[client_fd] =
                std::stoll(cmd[2]);
                
                continue;
            }
            std::string response = resp_simple_string("OK");
            send_resp(client_fd, response);
        }
        else if(cmd[0] == "PSYNC")
        {
            replica_fds.push_back(client_fd);

            std::string response = "+FULLRESYNC " + master_replid + " 0\r\n";
            send_resp(client_fd, response);

            std::string header = "$" + std::to_string(empty_rdb.size()) + "\r\n";
            send_resp(client_fd, header);
            send_resp(client_fd, empty_rdb);
        }
        else if(cmd[0] == "WAIT")
        {
            int needed = std::stoi(cmd[1]);
            int timeout_ms = std::stoi(cmd[2]);

            if(master_repl_offset == 0)
            {
                std::string response = resp_integer(replica_fds.size());
                send_resp(client_fd, response);
                continue;
            }
            std::string getack =
                resp_array({
                    "REPLCONF",
                    "GETACK",
                    "*"
                });

            for(int replica_fd : replica_fds)
            {
                send_resp(replica_fd, getack);
            }

            int acknowledged = 0;

            auto deadline =
                std::chrono::steady_clock::now() +
                std::chrono::milliseconds(timeout_ms);

            while(std::chrono::steady_clock::now() < deadline)
            {
                acknowledged = 0;

                for(auto &[fd, offset] : replica_offsets)
                {
                    if(offset >= master_repl_offset)
                        acknowledged++;
                }

                if(acknowledged >= needed)
                    break;

                std::this_thread::sleep_for(
                    std::chrono::milliseconds(10));
            }

            std::string response = resp_integer(acknowledged);
            send_resp(client_fd, response);
        }
        else if(cmd[0] == "XADD")
        {
            std::string key = cmd[1];
            std::string id  = cmd[2];
            
            if(id == "*")
            {
                long long ms = current_time_ms();
                long long seq = 0;

                auto& stream = stream_store[key];

                if(!stream.empty())
                {
                    auto [last_ms, last_seq] = parse_stream_id(stream.back().id);
                    if(last_ms == ms)
                    {
                        seq = last_seq + 1;
                    }
                }

                id =
                    std::to_string(ms)
                    + "-"
                    + std::to_string(seq);
            }
            if(id.find("-*") != std::string::npos)
            {
                size_t dash = id.find('-');
                long long ms = std::stoll(id.substr(0, dash));
                long long seq;

                auto& stream = stream_store[key];

                bool found_same_ms = false;
                long long last_seq_for_ms = -1;

                for(const auto& entry : stream)
                {
                    auto [entry_ms, entry_seq] = parse_stream_id(entry.id);

                    if(entry_ms == ms)
                    {
                        found_same_ms = true;
                        last_seq_for_ms = entry_seq;
                    }
                }

                if(found_same_ms)
                {
                    seq = last_seq_for_ms + 1;
                }
                else
                {
                    seq = (ms == 0) ? 1 : 0;
                }

                id =
                    std::to_string(ms)
                    + "-"
                    + std::to_string(seq);
            }

            auto [new_ms, new_seq] = parse_stream_id(id);
            // 0-0 is always invalid
            if(new_ms == 0 && new_seq == 0)
            {
                send_resp(
                    client_fd,
                    resp_error(
                        "ERR The ID specified in XADD must be greater than 0-0"
                    )
                );
                continue;
            }

            auto& stream = stream_store[key];
            // Validate against last entry if stream isn't empty
            if(!stream.empty())
            {
                auto [last_ms, last_seq] = parse_stream_id(stream.back().id);
                bool valid = false;
                if(new_ms > last_ms)
                {
                    valid = true;
                }
                else if(new_ms == last_ms && new_seq > last_seq)
                {
                    valid = true;
                }
                if(!valid)
                {
                    send_resp(
                        client_fd,
                        resp_error(
                            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                        )
                    );
                    continue;
                }
            }

            // Create entry only after validation succeeds
            StreamEntry entry;
            entry.id = id;

            for(size_t i = 3; i + 1 < cmd.size(); i += 2)
            {
                entry.fields.push_back(
                {
                    cmd[i],
                    cmd[i + 1]
                });
            }

            stream.push_back(entry);

            send_resp(client_fd, resp_bulk_string(id)
            );
        }
        else if(cmd[0] == "TYPE")
        {
            std::string key = cmd[1];

            auto exp_it = expiry_store.find(key);
            if(exp_it != expiry_store.end())
            {
                if(current_time_ms() >= exp_it->second)
                {
                    kv_store.erase(key);
                    expiry_store.erase(key);
                }
            }

            if(kv_store.find(key) != kv_store.end())
            {
                send_resp(client_fd, resp_simple_string("string"));
            }
            else if(stream_store.find(key) != stream_store.end())
            {
                send_resp(client_fd, resp_simple_string("stream"));
            }
            else if(zset_store.find(key) != zset_store.end())
            {
                send_resp(client_fd,
                    resp_simple_string("zset"));
            }
            else
            {
                send_resp(client_fd, resp_simple_string("none"));
            }
        }
        else if(cmd[0] == "XRANGE")
        {
            std::string key = cmd[1];
            std::string start = normalize_start_id(cmd[2]);
            std::string end = normalize_end_id(cmd[3]);

            auto it = stream_store.find(key);

            if(it == stream_store.end())
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            std::string response;
            int count = 0;

            for(const auto& entry : it->second)
            {
                if(compare_ids(entry.id, start) >= 0 &&
                compare_ids(entry.id, end) <= 0)
                {
                    count++;
                }
            }

            response =
                "*" + std::to_string(count) + "\r\n";

            for(const auto& entry : it->second)
            {
                if(compare_ids(entry.id, start) < 0 ||
                compare_ids(entry.id, end) > 0)
                {
                    continue;
                }

                response += "*2\r\n";

                response +=
                    resp_bulk_string(entry.id);

                response +=
                    "*" +
                    std::to_string(
                        entry.fields.size() * 2
                    ) +
                    "\r\n";

                for(const auto& field :
                    entry.fields)
                {
                    response +=
                        resp_bulk_string(field.first);

                    response +=
                        resp_bulk_string(field.second);
                }
            }

            send_resp(client_fd, response);
        }
        else if(cmd[0] == "XREAD")
        {
            auto toUpper = [](std::string s) {
                for(char& c : s) c = std::toupper((unsigned char)c);
                return s;
            };

            bool blocking = false;
            int timeout_ms = 0;
            int streams_index = 1;

            if(cmd.size() >= 2 && toUpper(cmd[1]) == "BLOCK")
            {
                blocking = true;
                timeout_ms = std::stoi(cmd[2]);
                streams_index = 4; // skip BLOCK <ms> STREAMS
            }
            else
            {
                streams_index = 2; // skip STREAMS
            }

            int stream_count = (cmd.size() - streams_index) / 2;

            // Resolve all IDs upfront — '$' becomes the current last ID
            // (must happen before any compare_ids call)
            std::vector<std::string> resolved_ids;
            for(int i = 0; i < stream_count; i++)
            {
                std::string key      = cmd[streams_index + i];
                std::string start_id = cmd[streams_index + stream_count + i];

                if(start_id == "$")
                {
                    auto it = stream_store.find(key);
                    if(it != stream_store.end() && !it->second.empty())
                        start_id = it->second.back().id;
                    else
                        start_id = "0-0";
                }
                resolved_ids.push_back(start_id);
            }

            // Build response using resolved IDs
            auto build_multi_xread = [&]() -> std::string {
                std::vector<std::string> stream_responses;

                for(int i = 0; i < stream_count; i++)
                {
                    std::string key      = cmd[streams_index + i];
                    std::string start_id = resolved_ids[i];

                    auto it = stream_store.find(key);
                    if(it == stream_store.end()) continue;

                    std::vector<StreamEntry> matches;
                    for(const auto& entry : it->second)
                    {
                        if(compare_ids(entry.id, start_id) > 0)
                            matches.push_back(entry);
                    }
                    if(matches.empty()) continue;

                    std::string sr;
                    sr += "*2\r\n";
                    sr += resp_bulk_string(key);
                    sr += "*" + std::to_string(matches.size()) + "\r\n";

                    for(const auto& entry : matches)
                    {
                        sr += "*2\r\n";
                        sr += resp_bulk_string(entry.id);
                        sr += "*" + std::to_string(entry.fields.size() * 2) + "\r\n";
                        for(const auto& field : entry.fields)
                        {
                            sr += resp_bulk_string(field.first);
                            sr += resp_bulk_string(field.second);
                        }
                    }
                    stream_responses.push_back(sr);
                }

                if(stream_responses.empty()) return "";

                std::string response =
                    "*" + std::to_string(stream_responses.size()) + "\r\n";
                for(const auto& sr : stream_responses)
                    response += sr;
                return response;
            };

            std::string response = build_multi_xread();

            if(!response.empty())
            {
                send_resp(client_fd, response);
                continue;
            }

            if(blocking)
            {
                auto deadline =
                    std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);

                bool sent = false;
                while(timeout_ms == 0 || std::chrono::steady_clock::now() < deadline)
                {
                    response = build_multi_xread();
                    if(!response.empty())
                    {
                        send_resp(client_fd, response);
                        sent = true;
                        break;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }

                if(!sent)
                    send_resp(client_fd, "*-1\r\n");

                continue;
            }

            send_resp(client_fd, "*0\r\n");
        }
        else if(cmd[0] == "INCR")
        {
            send_resp(client_fd, execute_command(cmd));
        }
        else if(cmd[0] == "MULTI")
        {
            in_transaction[client_fd] = true;
            send_resp(client_fd, resp_simple_string("OK"));
        }
        else if(cmd[0] == "EXEC")
        {
            if(!in_transaction[client_fd])
            {
                send_resp(
                    client_fd,
                    resp_error("ERR EXEC without MULTI")
                );
                continue;
            }

            auto& queue = transaction_queue[client_fd];

            std::string response =
                "*" + std::to_string(queue.size()) + "\r\n";

            for(const auto& queued_cmd : queue)
            {
                response += execute_command(queued_cmd);
            }

            queue.clear();
            in_transaction[client_fd] = false;

            send_resp(client_fd, response);
        }
        else if(cmd[0] == "DISCARD")
        {
            if(!in_transaction[client_fd])
            {
                send_resp(client_fd, resp_error("ERR DISCARD without MULTI"));
                continue;
            }

            transaction_queue[client_fd].clear();
            in_transaction[client_fd] = false;

            send_resp(client_fd, resp_simple_string("OK"));
        }
        else if(cmd[0] == "RPUSH")
        {
            std::string key = cmd[1];

            auto& list = list_store[key];

            int pushed = 0;

            for(size_t i = 2; i < cmd.size(); i++)
            {
                list.push_back(cmd[i]);
                pushed++;
            }

            int return_length = list.size();

            auto wait_it = blpop_waiters.find(key);

            while(wait_it != blpop_waiters.end() &&
                !wait_it->second.empty() &&
                !list.empty())
            {
                std::string value = list.front();
                list.erase(list.begin());

                wake_blpop_client(key, value);

                wait_it = blpop_waiters.find(key);
            }

            send_resp(
                client_fd,
                resp_integer(return_length)
            );
        }
        else if(cmd[0] == "LRANGE")
        {
            std::string key = cmd[1];
        
            int start = std::stoi(cmd[2]);
            int stop  = std::stoi(cmd[3]);
            auto it = list_store.find(key);

            if(it == list_store.end())
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            auto& list = it->second;
            int n = list.size();

            if(start < 0)
            {
                start = n + start;

                if(start < 0)
                    start = 0;
            }

            if(stop < 0)
            {
                stop = n + stop;

                if(stop < 0)
                    stop = 0;
            }

            if(start >= n)
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            if(stop >= n)
            {
                stop = n - 1;
            }

            if(start > stop)
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            std::vector<std::string> result;

            for(int i = start; i <= stop; i++)
            {
                result.push_back(list[i]);
            }

            send_resp(
                client_fd,
                resp_bulk_string_array(result)
            );
        }
        else if(cmd[0] == "LPUSH")
        {
            std::string key = cmd[1];

            auto& list = list_store[key];

            for(size_t i = 2; i < cmd.size(); i++)
            {
                list.insert(list.begin(), cmd[i]);
            }

            send_resp(client_fd, resp_integer(list.size()));
        }
        else if(cmd[0] == "LLEN")
        {
            std::string key = cmd[1];

            auto it = list_store.find(key);

            if(it == list_store.end())
            {
                send_resp(client_fd, resp_integer(0));
                continue;
            }

            send_resp(
                client_fd, resp_integer(it->second.size()));
        }
        else if(cmd[0] == "LPOP")
        {
            std::string key = cmd[1];

            auto it = list_store.find(key);

            if(it == list_store.end() || it->second.empty())
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
                continue;
            }

            auto& list = it->second;

            // LPOP key
            if(cmd.size() == 2)
            {
                std::string value = list.front();

                list.erase(list.begin());

                send_resp(
                    client_fd,
                    resp_bulk_string(value)
                );
                continue;
            }

            // LPOP key count
            int count = std::stoi(cmd[2]);

            if(count > (int)list.size())
            {
                count = list.size();
            }

            std::vector<std::string> removed;

            for(int i = 0; i < count; i++)
            {
                removed.push_back(list.front());
                list.erase(list.begin());
            }

            send_resp(
                client_fd,
                resp_bulk_string_array(removed)
            );
        }
        else if(cmd[0] == "BLPOP")
        {
            std::string key = cmd[1];
            double timeout_seconds = std::stod(cmd[2]);
            long long deadline_ms = 0;

            if(timeout_seconds > 0)
            {
                deadline_ms =
                    current_time_ms() +
                    static_cast<long long>(
                        timeout_seconds * 1000
                    );
            }
            auto it = list_store.find(key);

            if(it != list_store.end() &&
            !it->second.empty())
            {
                std::string value =
                    it->second.front();

                it->second.erase(
                    it->second.begin()
                );

                send_resp(
                    client_fd,
                    resp_bulk_string_array({
                        key,
                        value
                    })
                );

                continue;
            }

            blpop_waiters[key].push_back(
                {
                    client_fd,
                    deadline_ms
                }
            );
            if(deadline_ms != 0)
            {
                while(true)
                {
                    bool still_waiting = false;

                    auto wait_it = blpop_waiters.find(key);

                    if(wait_it != blpop_waiters.end())
                    {
                        for(const auto& waiter : wait_it->second)
                        {
                            if(waiter.fd == client_fd)
                            {
                                still_waiting = true;
                                break;
                            }
                        }
                    }

                    if(!still_waiting)
                    {
                        // RPUSH already served this client
                        break;
                    }

                    if(current_time_ms() >= deadline_ms)
                    {
                        auto& waiters = blpop_waiters[key];

                        waiters.erase(
                            std::remove_if(
                                waiters.begin(),
                                waiters.end(),
                                [client_fd](const BlockedClient& b)
                                {
                                    return b.fd == client_fd;
                                }
                            ),
                            waiters.end()
                        );

                        send_resp(client_fd, "*-1\r\n");
                        break;
                    }

                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(5)
                    );
                }
            }

            continue;
        }
        else if(cmd[0] == "SUBSCRIBE")
        {
            subscribed_mode[client_fd] = true;

            std::string channel = cmd[1];

            auto& subscriptions =
                client_subscriptions[client_fd];

            bool already_subscribed =
                subscriptions.count(channel);

            if(!already_subscribed)
            {
                subscriptions.insert(channel);
                channel_subscribers[channel].push_back(client_fd);
            }

            int count = subscriptions.size();

            std::string response;

            response += "*3\r\n";
            response += resp_bulk_string("subscribe");
            response += resp_bulk_string(channel);
            response += resp_integer(count);

            send_resp(client_fd, response);
        }
        else if(cmd[0] == "PUBLISH")
        {
            std::string channel = cmd[1];
            std::string message = cmd[2];

            auto it = channel_subscribers.find(channel);

            int subscriber_count = 0;

            if(it != channel_subscribers.end())
            {
                subscriber_count = it->second.size();

                std::string pubsub_msg =
                    resp_pubsub_message(
                        channel,
                        message
                    );

                for(int subscriber_fd : it->second)
                {
                    send_resp(
                        subscriber_fd,
                        pubsub_msg
                    );
                }
            }

            send_resp(
                client_fd,
                resp_integer(subscriber_count)
            );
        }
        else if(cmd[0] == "UNSUBSCRIBE")
        {
            std::string channel = cmd[1];

            auto& subscriptions =
                client_subscriptions[client_fd];

            auto sub_it =
                subscriptions.find(channel);

            if(sub_it != subscriptions.end())
            {
                subscriptions.erase(sub_it);

                auto chan_it =
                    channel_subscribers.find(channel);

                if(chan_it != channel_subscribers.end())
                {
                    auto& subscribers =
                        chan_it->second;

                    subscribers.erase(
                        std::remove(
                            subscribers.begin(),
                            subscribers.end(),
                            client_fd
                        ),
                        subscribers.end()
                    );
                }
            }

            int remaining =
                subscriptions.size();

            send_resp(
                client_fd,
                resp_unsubscribe(
                    channel,
                    remaining
                )
            );

            if(remaining == 0)
            {
                subscribed_mode[client_fd] = false;
            }
        }
        else if(cmd[0] == "ZADD")
        {
            std::string key = cmd[1];
            double score = std::stod(cmd[2]);
            std::string member = cmd[3];

            auto& zset = zset_store[key];

            bool found = false;

            for(auto& entry : zset)
            {
                if(entry.member == member)
                {
                    entry.score = score;
                    found = true;
                    break;
                }
            }

            if(!found)
            {
                zset.push_back({
                    score,
                    member
                });
            }

            std::sort(
                zset.begin(),
                zset.end(),
                [](const ZSetEntry& a,
                const ZSetEntry& b)
                {
                    if(a.score != b.score)
                        return a.score < b.score;

                    return a.member < b.member;
                }
            );

            send_resp(
                client_fd,
                resp_integer(found ? 0 : 1)
            );
        }
        else if(cmd[0] == "ZRANK")
        {
            std::string key = cmd[1];
            std::string member = cmd[2];

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
                continue;
            }

            auto& zset = it->second;

            bool found = false;

            for(size_t i = 0; i < zset.size(); i++)
            {
                if(zset[i].member == member)
                {
                    send_resp(
                        client_fd,
                        resp_integer(i)
                    );

                    found = true;
                    break;
                }
            }

            if(!found)
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
            }
        }
        else if(cmd[0] == "ZRANGE")
        {
            std::string key = cmd[1];

            int start = std::stoi(cmd[2]);
            int stop  = std::stoi(cmd[3]);

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            auto& zset = it->second;

            int n = zset.size();

            if(start < 0)
            {
                start = n + start;

                if(start < 0)
                    start = 0;
            }

            if(stop < 0)
            {
                stop = n + stop;

                if(stop < 0)
                    stop = 0;
            }

            if(start >= n)
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            if(stop >= n)
            {
                stop = n - 1;
            }

            if(start > stop)
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            std::vector<std::string> members;

            for(int i = start; i <= stop; i++)
            {
                members.push_back(
                    zset[i].member
                );
            }

            send_resp(
                client_fd,
                resp_bulk_string_array(members)
            );
        }
        else if(cmd[0] == "ZCARD")
        {
            std::string key = cmd[1];

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(
                    client_fd,
                    resp_integer(0)
                );
                continue;
            }

            send_resp(client_fd, resp_integer(it->second.size()));
        }
        else if(cmd[0] == "ZSCORE")
        {
            std::string key = cmd[1];
            std::string member = cmd[2];

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
                continue;
            }

            bool found = false;

            for(const auto& entry : it->second)
            {
                if(entry.member == member)
                {
                    send_resp(
                        client_fd,
                        resp_bulk_string(
                            score_to_string(entry.score)
                        )
                    );

                    found = true;
                    break;
                }
            }

            if(!found)
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
            }
        }
        else if(cmd[0] == "ZREM")
        {
            std::string key = cmd[1];
            std::string member = cmd[2];

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(
                    client_fd,
                    resp_integer(0)
                );
                continue;
            }

            auto& zset = it->second;

            auto old_size = zset.size();

            zset.erase(
                std::remove_if(
                    zset.begin(),
                    zset.end(),
                    [&member](const ZSetEntry& entry)
                    {
                        return entry.member == member;
                    }
                ),
                zset.end()
            );

            send_resp(
                client_fd,
                resp_integer(
                    old_size != zset.size() ? 1 : 0
                )
            );
        }
        else if(cmd[0] == "GEOADD")
        {
            std::string key = cmd[1];

            double longitude = std::stod(cmd[2]);
            double latitude  = std::stod(cmd[3]);

            std::string member = cmd[4];

            bool valid_longitude =
                longitude >= -180.0 &&
                longitude <= 180.0;

            bool valid_latitude =
                latitude >= -85.05112878 &&
                latitude <= 85.05112878;

            if(!valid_longitude || !valid_latitude)
            {
                send_resp(
                    client_fd,
                    resp_error(
                        "ERR invalid longitude,latitude pair"
                    )
                );
                continue;
            }

            uint64_t geo_score =
                geo_encode(
                    latitude,
                    longitude
                );

            auto& zset = zset_store[key];

            bool found = false;

            for(auto& entry : zset)
            {
                if(entry.member == member)
                {
                    entry.score =
                        static_cast<double>(geo_score);

                    found = true;
                    break;
                }
            }

            if(!found)
            {
                zset.push_back(
                {
                    static_cast<double>(geo_score),
                    member
                });
            }

            std::sort(
                zset.begin(),
                zset.end(),
                [](const ZSetEntry& a,
                const ZSetEntry& b)
                {
                    if(a.score != b.score)
                        return a.score < b.score;

                    return a.member < b.member;
                }
            );

            send_resp(
                client_fd,
                resp_integer(found ? 0 : 1)
            );
        }
        else if(cmd[0] == "GEOPOS")
        {
            std::string key = cmd[1];

            int member_count = cmd.size() - 2;

            std::string response =
                "*" + std::to_string(member_count) + "\r\n";

            auto zset_it = zset_store.find(key);

            for(int i = 2; i < cmd.size(); i++)
            {
                std::string member = cmd[i];

                bool found = false;

                if(zset_it != zset_store.end())
                {
                    for(const auto& entry : zset_it->second)
                    {
                        if(entry.member == member)
                        {
                            found = true;
                            break;
                        }
                    }
                }

                if(found)
                {
                    const auto& zset = zset_it->second;

                    for(const auto& entry : zset)
                    {
                        if(entry.member == member)
                        {
                            Coordinates coords =
                                geo_decode(
                                    static_cast<uint64_t>(
                                        entry.score
                                    )
                                );

                            response += "*2\r\n";

                            response +=
                                resp_bulk_string(
                                    double_to_string(
                                        coords.longitude
                                    )
                                );

                            response +=
                                resp_bulk_string(
                                    double_to_string(
                                        coords.latitude
                                    )
                                );

                            found = true;
                            break;
                        }
                    }
                }
                else
                {
                    response += "*-1\r\n";
                }
            }

            send_resp(client_fd, response);
        }
        else if(cmd[0] == "GEODIST")
        {
            std::string key = cmd[1];
            std::string member1 = cmd[2];
            std::string member2 = cmd[3];

            auto it = zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
                continue;
            }

            bool found1 = false;
            bool found2 = false;

            Coordinates coord1;
            Coordinates coord2;

            for(const auto& entry : it->second)
            {
                if(entry.member == member1)
                {
                    coord1 =
                        geo_decode(
                            static_cast<uint64_t>(
                                entry.score
                            )
                        );

                    found1 = true;
                }

                if(entry.member == member2)
                {
                    coord2 =
                        geo_decode(
                            static_cast<uint64_t>(
                                entry.score
                            )
                        );

                    found2 = true;
                }
            }

            if(!found1 || !found2)
            {
                send_resp(
                    client_fd,
                    resp_null_bulk_string()
                );
                continue;
            }

            double distance =
                haversine_distance(
                    coord1.latitude,
                    coord1.longitude,
                    coord2.latitude,
                    coord2.longitude
                );

            send_resp(
                client_fd,
                resp_bulk_string(
                    distance_to_string(
                        distance
                    )
                )
            );
        }
        else if(cmd[0] == "GEOSEARCH")
        {
            std::string key = cmd[1];

            double center_lon =
                std::stod(cmd[3]);

            double center_lat =
                std::stod(cmd[4]);

            double radius =
                std::stod(cmd[6]);

            std::string unit =
                cmd[7];

            double radius_meters =
                radius_in_meters(
                    radius,
                    unit
                );

            auto it =
                zset_store.find(key);

            if(it == zset_store.end())
            {
                send_resp(client_fd, "*0\r\n");
                continue;
            }

            std::vector<std::string> matches;

            for(const auto& entry : it->second)
            {
                Coordinates coords =
                    geo_decode(
                        static_cast<uint64_t>(
                            entry.score
                        )
                    );

                double distance =
                    haversine_distance(
                        center_lat,
                        center_lon,
                        coords.latitude,
                        coords.longitude
                    );

                if(distance <= radius_meters)
                {
                    matches.push_back(
                        entry.member
                    );
                }
            }

            send_resp(
                client_fd,
                resp_bulk_string_array(
                    matches
                )
            );
        }
        else if(cmd[0] == "ACL")
        {
            if(cmd[1] == "WHOAMI")
            {
                send_resp(
                    client_fd,
                    resp_bulk_string("default")
                );
            }
            else if(cmd[1] == "GETUSER")
            {
                std::string response;

                response += "*4\r\n";

                response +=
                    resp_bulk_string("flags");

                if(default_user_nopass)
                {
                    response +=
                        resp_bulk_string_array(
                        {
                            "nopass"
                        });
                }
                else
                {
                    response += "*0\r\n";
                }

                response +=
                    resp_bulk_string("passwords");

                response +=
                    resp_bulk_string_array(
                        default_user_passwords
                    );

                send_resp(
                    client_fd,
                    response
                );
            }
            else if(cmd[1] == "SETUSER")
            {
                std::string username = cmd[2];

                if(username == "default")
                {
                    for(size_t i = 3; i < cmd.size(); i++)
                    {
                        if(!cmd[i].empty() &&
                        cmd[i][0] == '>')
                        {
                            std::string password =
                                cmd[i].substr(1);

                            default_user_passwords.clear();

                            default_user_passwords.push_back(
                                sha256(password)
                            );

                            default_user_nopass = false;
                        }
                    }

                    send_resp(
                        client_fd,
                        resp_simple_string("OK")
                    );
                }
            }


        }
        else if(cmd[0] == "AUTH")
        {
            std::string username = cmd[1];
            std::string password = cmd[2];

            std::string hash = sha256(password);

            bool valid = false;

            for(const auto& stored_hash :
                default_user_passwords)
            {
                if(stored_hash == hash)
                {
                    valid = true;
                    break;
                }
            }

            if(valid)
            {
                authenticated_clients[client_fd] = true;

                send_resp(
                    client_fd,
                    resp_simple_string("OK")
                );
            }
            else
            {
                send_resp(
                    client_fd,
                    resp_error(
                        "WRONGPASS invalid username-password pair or user is disabled"
                    )
                );
            }
        }
    }
  
    for(auto& [key, waiters] : blpop_waiters)
    {
        waiters.erase(
            std::remove_if(
                waiters.begin(),
                waiters.end(),
                [client_fd](const BlockedClient& b)
                {
                    return b.fd == client_fd;
                }
            ),
            waiters.end()
        );
    }

    for(auto& [channel, subscribers] : channel_subscribers)
    {
        subscribers.erase(
            std::remove(
                subscribers.begin(),
                subscribers.end(),
                client_fd
            ),
            subscribers.end()
        );
    }

    transaction_queue.erase(client_fd);
    in_transaction.erase(client_fd);
    client_subscriptions.erase(client_fd);
    subscribed_mode.erase(client_fd);
    authenticated_clients.erase(client_fd);
    close(client_fd);
}

// Apply a parsed RESP command in replica context (no response sent to master)
void apply_replica_command(const std::vector<std::string>& parts)
{
    if (parts.empty()) return;

    std::string cmd_name = parts[0];
    for (auto& c : cmd_name) c = toupper(c);

    if (cmd_name == "SET" && parts.size() >= 3)
    {
        std::string key   = parts[1];
        std::string value = parts[2];
        kv_store[key] = value;

        if (parts.size() >= 5)
        {
            std::string opt = parts[3];
            for (auto& c : opt) c = toupper(c);

            if (opt == "PX")
            {
                long long ttl = std::stoll(parts[4]);
                expiry_store[key] = current_time_ms() + ttl;
            }
            else if (opt == "EX")
            {
                long long ttl = std::stoll(parts[4]) * 1000;
                expiry_store[key] = current_time_ms() + ttl;
            }
        }
    }
    else if (cmd_name == "DEL" && parts.size() >= 2)
    {
        for (size_t i = 1; i < parts.size(); i++)
        {
            kv_store.erase(parts[i]);
            expiry_store.erase(parts[i]);
        }
    }
}

void connect_to_master()
{
    int master_fd = socket(AF_INET, SOCK_STREAM, 0);
    if(master_fd < 0) return;

    sockaddr_in master_addr{};
    master_addr.sin_family = AF_INET;
    master_addr.sin_port = htons(master_port);

    if(master_host == "localhost") master_host = "127.0.0.1";

    inet_pton(AF_INET, master_host.c_str(), &master_addr.sin_addr);

    if(connect(master_fd, (sockaddr*)&master_addr, sizeof(master_addr)) < 0)
    {
        close(master_fd);
        return;
    }

    char buffer[4096];

    // PING
    std::string ping = "*1\r\n$4\r\nPING\r\n";
    send_resp(master_fd, ping);
    recv(master_fd, buffer, sizeof(buffer), 0);

    // REPLCONF listening-port <PORT>
    std::string port_str = std::to_string(server_port);
    std::string replconf_port =
        resp_array({
            "REPLCONF",
            "listening-port",
            port_str
        });
    send_resp(master_fd, replconf_port);
    recv(master_fd, buffer, sizeof(buffer), 0);

    // REPLCONF capa psync2
    std::string replconf_capa =
        resp_array({
            "REPLCONF",
            "capa",
            "psync2"
        });
    send_resp(master_fd, replconf_capa);
    recv(master_fd, buffer, sizeof(buffer), 0);

    // PSYNC ? -1
    std::string psync =
        resp_array({
            "PSYNC",
            "?",
            "-1"
        });
    send_resp(master_fd, psync);

    // Receive FULLRESYNC + RDB (may all arrive in one or more TCP segments)
    // We read until we've consumed the RDB, then fall through to propagation loop.
    // Strategy: read until we see the RDB header "$<N>\r\n" and skip N bytes of RDB data.
    std::string incoming;
    bool rdb_consumed = false;

    while (!rdb_consumed)
    {
        memset(buffer, 0, sizeof(buffer));
        ssize_t n = recv(master_fd, buffer, sizeof(buffer), 0);
        if (n <= 0) return;
        incoming.append(buffer, n);

        // Look for the RDB bulk-string header after the FULLRESYNC line
        // FULLRESYNC ends with \r\n, then comes $<len>\r\n<rdb bytes>
        size_t dollar = incoming.find('$');
        if (dollar == std::string::npos) continue;

        size_t hdr_end = incoming.find("\r\n", dollar);
        if (hdr_end == std::string::npos) continue;

        int rdb_len = std::stoi(incoming.substr(dollar + 1, hdr_end - dollar - 1));
        size_t rdb_start = hdr_end + 2;

        if (incoming.size() >= rdb_start + (size_t)rdb_len)
        {
            // We have the full RDB; trim it off and keep any trailing bytes
            incoming.erase(0, rdb_start + rdb_len);
            rdb_consumed = true;
        }
    }

    // Now `incoming` may already contain the first propagated command bytes.
    // Enter the propagation loop: parse full RESP arrays and apply them silently.
    while (true)
    {
        // Try to parse as many complete RESP arrays as possible from `incoming`
        while (true)
        {
            if (incoming.empty() || incoming[0] != '*') break;

            size_t first_crlf = incoming.find("\r\n");
            if (first_crlf == std::string::npos) break;

            int num_args = std::stoi(incoming.substr(1, first_crlf - 1));
            size_t pos = first_crlf + 2;

            std::vector<std::string> parts;
            bool complete = true;

            for (int i = 0; i < num_args; i++)
            {
                if (pos >= incoming.size() || incoming[pos] != '$')
                { complete = false; break; }

                size_t len_end = incoming.find("\r\n", pos);
                if (len_end == std::string::npos) { complete = false; break; }

                int bulk_len = std::stoi(incoming.substr(pos + 1, len_end - pos - 1));
                size_t data_start = len_end + 2;

                if (data_start + (size_t)bulk_len + 2 > incoming.size())
                { complete = false; break; }

                parts.push_back(incoming.substr(data_start, bulk_len));
                pos = data_start + bulk_len + 2;
            }

            if (!complete) break;

            incoming.erase(0, pos);

            if (parts.size() >= 3)
            {
                std::string cmd = parts[0];
                std::string subcmd = parts[1];

                for (auto &c : cmd) c = toupper(c);
                for (auto &c : subcmd) c = toupper(c);

                if (cmd == "REPLCONF" &&
                    subcmd == "GETACK" &&
                    parts[2] == "*")
                {
                    std::string offset_str =
                        std::to_string(replica_offset);

                    std::string ack =
                        resp_array({
                            "REPLCONF",
                            "ACK",
                            offset_str
                        });

                    send_resp(master_fd, ack);
                    replica_offset += pos;
                    continue;
                }
            }

            apply_replica_command(parts);
            replica_offset += pos;
        }

        // Read more data from master
        memset(buffer, 0, sizeof(buffer));
        ssize_t n = recv(master_fd, buffer, sizeof(buffer), 0);
        if (n <= 0) break;
        incoming.append(buffer, n);
    }
}

int main(int argc, char **argv)
{
  for (int i = 1; i < argc; i++)
  {
    std::string arg = argv[i];

    if (arg == "--dir" && i + 1 < argc)
      redis_dir = argv[++i];
    else if (arg == "--dbfilename" && i + 1 < argc)
      redis_dbfilename = argv[++i];
    else if (arg == "--port" && i + 1 < argc)
      server_port = std::stoi(argv[++i]);
    else if(arg == "--replicaof" && i + 1 < argc)
    {
        is_replica = true;
        std::string replica_arg = argv[++i];
        size_t space_pos = replica_arg.find(' ');

        if(space_pos != std::string::npos)
        {
            master_host = replica_arg.substr(0, space_pos);
            master_port = std::stoi(replica_arg.substr(space_pos + 1));
        }
    }
  }

  load_rdb();

  if(is_replica)
  {
      // Run the master connection in a background thread so the server
      // can still accept client connections while receiving propagated commands.
      std::thread(connect_to_master).detach();
  }

  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0)
  {
    std::cerr << "Failed to create server socket\n";
    return 1;
  }

  int reuse = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0)
  {
    std::cerr << "setsockopt failed\n";
    return 1;
  }

  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(server_port);

  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) != 0)
  {
    std::cerr << "Failed to bind to port 6379\n";
    return 1;
  }

  int connection_backlog = 5;
  if (listen(server_fd, connection_backlog) != 0)
  {
    std::cerr << "listen failed\n";
    return 1;
  }

  std::cout << "Waiting for a client to connect...\n";
  while (true)
  {
    struct sockaddr_in client_addr;
    socklen_t client_addr_len = sizeof(client_addr);
    int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_addr_len);
    if (client_fd < 0)
    {
      std::cerr << "accept_failed\n";
      continue;
    }
    std::cout << "Client connected\n";
    std::thread(handle_client, client_fd).detach();
  }

  close(server_fd);
  return 0;
}