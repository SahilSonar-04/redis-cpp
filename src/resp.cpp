#include "resp.h"
#include <sys/socket.h>
#include <sstream>

std::string resp_simple_string(const std::string& s)
{
    return "+" + s + "\r\n";
}

std::string resp_bulk_string(const std::string& s)
{
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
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
    std::string result = "*" + std::to_string(items.size()) + "\r\n";
    for (const auto& item : items)
        result += resp_bulk_string(item);
    return result;
}

std::string resp_null_array()
{
    return "*-1\r\n";
}

std::string resp_bulk_string_array(const std::vector<std::string>& items)
{
    std::string response = "*" + std::to_string(items.size()) + "\r\n";
    for (const auto& item : items)
        response += resp_bulk_string(item);
    return response;
}

std::string resp_error(const std::string& msg)
{
    return "-" + msg + "\r\n";
}

std::string resp_subscribe(const std::string& channel, int count)
{
    std::string response;
    response += "*3\r\n";
    response += resp_bulk_string("subscribe");
    response += resp_bulk_string(channel);
    response += resp_integer(count);
    return response;
}

std::string resp_unsubscribe(const std::string& channel, int remaining_count)
{
    std::string response;
    response += "*3\r\n";
    response += resp_bulk_string("unsubscribe");
    response += resp_bulk_string(channel);
    response += resp_integer(remaining_count);
    return response;
}

std::string resp_pubsub_message(const std::string& channel, const std::string& message)
{
    std::string response;
    response += "*3\r\n";
    response += resp_bulk_string("message");
    response += resp_bulk_string(channel);
    response += resp_bulk_string(message);
    return response;
}

std::vector<std::string> parse_resp(const std::string& request)
{
    std::vector<std::string> parts;

    // Inline command: "PING\r\n" or "PING\n" — not a RESP array
    if (!request.empty() && request[0] != '*' && request[0] != '$')
    {
        size_t end = request.find("\r\n");
        if (end == std::string::npos) end = request.find('\n');
        std::string line = request.substr(0, end == std::string::npos ? request.size() : end);
        std::istringstream iss(line);
        std::string token;
        while (iss >> token)
            parts.push_back(token);
        return parts;
    }

    size_t pos = 0;
    while (true)
    {
        pos = request.find('$', pos);
        if (pos == std::string::npos) break;

        size_t len_end  = request.find("\r\n", pos);
        pos = len_end + 2;
        size_t data_end = request.find("\r\n", pos);

        parts.push_back(request.substr(pos, data_end - pos));
        pos = data_end + 2;
    }
    return parts;
}

void send_resp(int fd, const std::string& resp)
{
    send(fd, resp.c_str(), resp.size(), 0);
}