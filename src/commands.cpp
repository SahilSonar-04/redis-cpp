#include "commands.h"
#include "store.h"
#include "resp.h"
#include "utils.h"
#include <fstream>

void wake_blpop_client(const std::string& key, const std::string& value)
{
    auto wait_it = blpop_waiters.find(key);
    if (wait_it == blpop_waiters.end() || wait_it->second.empty()) return;

    int client_fd = wait_it->second.front().fd;
    wait_it->second.erase(wait_it->second.begin());
    send_resp(client_fd, resp_bulk_string_array({ key, value }));
}

std::string execute_command(const std::vector<std::string>& cmd,
                            const std::string& request)
{
    if (cmd[0] == "SET")
    {
        std::string key   = cmd[1];
        std::string value = cmd[2];
        kv_store[key] = value;
        key_versions[key]++;
        // Mark dirty for any client watching this key (skip self — handled via fd param if needed)
        for (auto& [fd, keys] : watched_keys)
            if (keys.count(key)) watch_dirty[fd] = true;

        for (int replica_fd : replica_fds)
            if (!request.empty())
                send_resp(replica_fd, request);

        if (!request.empty())
            master_repl_offset += request.size();

        if (cmd.size() >= 5)
        {
            std::string opt = to_upper(cmd[3]);
            if (opt == "PX")
            {
                long long ttl = std::stoll(cmd[4]);
                expiry_store[key] = current_time_ms() + ttl;
            }
            else if (opt == "EX")
            {
                long long ttl = std::stoll(cmd[4]) * 1000;
                expiry_store[key] = current_time_ms() + ttl;
            }
        }

        if (appendonly == "yes")
        {
            std::ofstream aof(
                active_aof_path,
                std::ios::app
            );

            aof << request;

            if (appendfsync == "always")
                aof.flush();
        }
        return resp_simple_string("OK");
    }

    if (cmd[0] == "GET")
    {
        std::string key = cmd[1];
        auto exp_it = expiry_store.find(key);
        if (exp_it != expiry_store.end() && current_time_ms() >= exp_it->second)
        {
            kv_store.erase(key);
            expiry_store.erase(key);
        }
        auto it = kv_store.find(key);
        if (it == kv_store.end()) return resp_null_bulk_string();
        return resp_bulk_string(it->second);
    }

    if (cmd[0] == "INCR")
    {
        std::string key = cmd[1];
        auto it = kv_store.find(key);
        if (it == kv_store.end())
        {
            kv_store[key] = "1";
            return resp_integer(1);
        }
        try
        {
            long long value = std::stoll(it->second);
            it->second = std::to_string(++value);
            return resp_integer(value);
        }
        catch (...)
        {
            return resp_error("ERR value is not an integer or out of range");
        }
    }

    return resp_error("ERR unknown command");
}