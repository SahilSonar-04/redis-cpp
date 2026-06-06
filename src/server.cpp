#include "server.h"
#include "store.h"
#include "resp.h"
#include "utils.h"
#include "commands.h"
#include "geo.h"
#include "persistence.h"

#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <thread>
#include <chrono>
#include <iostream>

// ── Stream helpers ────────────────────────────────────────────────────────────

static std::pair<long long, long long> parse_stream_id(const std::string& id)
{
    size_t dash = id.find('-');
    return { std::stoll(id.substr(0, dash)), std::stoll(id.substr(dash + 1)) };
}

static int compare_ids(const std::string& a, const std::string& b)
{
    auto [a_ms, a_seq] = parse_stream_id(a);
    auto [b_ms, b_seq] = parse_stream_id(b);
    if (a_ms  < b_ms)  return -1;
    if (a_ms  > b_ms)  return  1;
    if (a_seq < b_seq) return -1;
    if (a_seq > b_seq) return  1;
    return 0;
}

static std::string normalize_start_id(const std::string& id)
{
    if (id == "-") return "0-0";
    if (id.find('-') == std::string::npos) return id + "-0";
    return id;
}

static std::string normalize_end_id(const std::string& id)
{
    if (id == "+") return "999999999999-999999999999";
    if (id.find('-') == std::string::npos) return id + "-999999999999";
    return id;
}

// ── handle_client ─────────────────────────────────────────────────────────────

void handle_client(int client_fd)
{
    {
        std::unique_lock<std::mutex> lock(global_mutex);
        authenticated_clients[client_fd] = default_user_nopass;
    }

    while (true)
    {
        char    buffer[1024] = {0};
        ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer), 0);
        if (bytes_received <= 0) break;

        std::string request(buffer, bytes_received);
        std::vector<std::string> cmd = parse_resp(request);

        std::cerr << "CMD:";
        for (auto &s : cmd)
            std::cerr << "[" << s << "]";
        std::cerr << "\n";

        if (cmd.empty()) continue;

        std::unique_lock<std::mutex> lock(global_mutex);

        // ── Auth gate ─────────────────────────────────────────────────────────
        if (!authenticated_clients[client_fd])
        {
            if (cmd[0] != "AUTH")
            {
                send_resp(client_fd, resp_error("NOAUTH Authentication required."));
                continue;
            }
        }

        // ── Pub/sub mode gate ─────────────────────────────────────────────────
        if (subscribed_mode[client_fd])
        {
            std::string command = to_upper(cmd[0]);
            bool allowed = command == "SUBSCRIBE"   || command == "UNSUBSCRIBE" ||
                           command == "PSUBSCRIBE"  || command == "PUNSUBSCRIBE" ||
                           command == "PING"        || command == "QUIT";
            if (!allowed)
            {
                send_resp(client_fd,
                    resp_error("ERR Can't execute '" + cmd[0] +
                        "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / "
                        "PING / QUIT / RESET are allowed in this context"));
                continue;
            }
        }

        // ── Transaction queue ─────────────────────────────────────────────────
        auto tx_it = in_transaction.find(client_fd);

        if (tx_it != in_transaction.end() &&
            tx_it->second &&
            cmd[0] != "EXEC" &&
            cmd[0] != "MULTI" &&
            cmd[0] != "DISCARD" &&
            cmd[0] != "WATCH" &&
            cmd[0] != "UNWATCH")
        {
            transaction_queue[client_fd].push_back(cmd);
            send_resp(client_fd, resp_simple_string("QUEUED"));
            continue;
        }

        // ── Command dispatch ──────────────────────────────────────────────────

        if (cmd[0] == "PING")
        {
            if (subscribed_mode[client_fd])
            {
                std::string r = "*2\r\n";
                r += resp_bulk_string("pong");
                r += resp_bulk_string("");
                send_resp(client_fd, r);
            }
            else
            {
                send_resp(client_fd, resp_simple_string("PONG"));
            }
        }

        else if (cmd[0] == "ECHO")
        {
            send_resp(client_fd, resp_bulk_string(cmd[1]));
        }

        else if (cmd[0] == "SET")
        {
            send_resp(client_fd, execute_command(cmd, request));
        }

        else if (cmd[0] == "GET")
        {
            send_resp(client_fd, execute_command(cmd));
        }

        else if (cmd[0] == "INCR")
        {
            send_resp(client_fd, execute_command(cmd));
        }

        else if (cmd[0] == "CONFIG")
        {
            if (cmd.size() >= 3 && cmd[1] == "GET")
            {
                std::string parameter = cmd[2];
                std::string value;
                if (parameter == "dir")
                    value = redis_dir;
                else if (parameter == "dbfilename")
                    value = redis_dbfilename;
                else if (parameter == "appendonly")
                    value = appendonly;
                else if (parameter == "appenddirname")
                    value = appenddirname;
                else if (parameter == "appendfilename")
                    value = appendfilename;
                else if (parameter == "appendfsync")
                    value = appendfsync;
                send_resp(client_fd, resp_array({ parameter, value }));
            }
        }

        else if (cmd[0] == "KEYS")
        {
            if (cmd.size() >= 2 && cmd[1] == "*")
            {
                std::vector<std::string> keys;
                for (auto& pair : kv_store)
                    keys.push_back(pair.first);
                send_resp(client_fd, resp_array(keys));
            }
        }

        else if (cmd[0] == "TYPE")
        {
            std::string key = cmd[1];
            auto exp_it = expiry_store.find(key);
            if (exp_it != expiry_store.end() && current_time_ms() >= exp_it->second)
            {
                kv_store.erase(key);
                expiry_store.erase(key);
            }
            if      (kv_store.find(key)     != kv_store.end())     send_resp(client_fd, resp_simple_string("string"));
            else if (stream_store.find(key) != stream_store.end())  send_resp(client_fd, resp_simple_string("stream"));
            else if (zset_store.find(key)   != zset_store.end())    send_resp(client_fd, resp_simple_string("zset"));
            else                                                     send_resp(client_fd, resp_simple_string("none"));
        }

        else if (cmd[0] == "INFO")
        {
            if (cmd.size() >= 2 && cmd[1] == "replication")
            {
                std::string info;
                if (is_replica)
                    info = "role:slave";
                else
                    info = "role:master\r\nmaster_replid:" + master_replid +
                           "\r\nmaster_repl_offset:" + std::to_string(master_repl_offset);
                send_resp(client_fd, resp_bulk_string(info));
            }
        }

        else if (cmd[0] == "REPLCONF")
        {
            if (cmd.size() >= 3 && cmd[1] == "ACK")
            {
                replica_offsets[client_fd] = std::stoll(cmd[2]);
                continue;
            }
            send_resp(client_fd, resp_simple_string("OK"));
        }

        else if (cmd[0] == "PSYNC")
        {
            replica_fds.push_back(client_fd);
            send_resp(client_fd, "+FULLRESYNC " + master_replid + " 0\r\n");
            send_resp(client_fd, "$" + std::to_string(empty_rdb.size()) + "\r\n");
            send_resp(client_fd, empty_rdb);
        }

        else if (cmd[0] == "WAIT")
        {
            int needed     = std::stoi(cmd[1]);
            int timeout_ms = std::stoi(cmd[2]);

            if (master_repl_offset == 0)
            {
                send_resp(client_fd, resp_integer(replica_fds.size()));
                continue;
            }

            std::string getack = resp_array({ "REPLCONF", "GETACK", "*" });
            for (int rfd : replica_fds)
                send_resp(rfd, getack);

            int  acknowledged = 0;
            auto deadline = std::chrono::steady_clock::now()
                          + std::chrono::milliseconds(timeout_ms);

            while (std::chrono::steady_clock::now() < deadline)
            {
                acknowledged = 0;
                for (auto& [fd, offset] : replica_offsets)
                    if (offset >= master_repl_offset) acknowledged++;
                if (acknowledged >= needed) break;
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                lock.lock();
            }
            send_resp(client_fd, resp_integer(acknowledged));
        }

        // ── Transactions ──────────────────────────────────────────────────────

        else if (cmd[0] == "MULTI")
        {
            in_transaction[client_fd] = true;
            send_resp(client_fd, resp_simple_string("OK"));
        }

        else if (cmd[0] == "EXEC")
        {
            if (!in_transaction[client_fd])
            {
                send_resp(client_fd, resp_error("ERR EXEC without MULTI"));
                continue;
            }

            bool aborted = false;

            for (auto& key : watched_keys[client_fd])
            {
                if (key_versions[key] !=
                    watched_versions[client_fd][key])
                {
                    aborted = true;
                    break;
                }
            }

            auto& queue = transaction_queue[client_fd];
            std::string response;
            if (!aborted)
            {
                response = "*" + std::to_string(queue.size()) + "\r\n";
                for (const auto& queued_cmd : queue)
                    response += execute_command(queued_cmd);
            }

            // Clear all watch + transaction state
            queue.clear();
            in_transaction[client_fd] = false;
            watched_keys.erase(client_fd);
            watch_dirty.erase(client_fd);

            send_resp(client_fd, aborted ? resp_null_array() : response);
        }

        else if (cmd[0] == "DISCARD")
        {
            if (!in_transaction[client_fd])
            {
                send_resp(client_fd, resp_error("ERR DISCARD without MULTI"));
                continue;
            }
            transaction_queue[client_fd].clear();
            in_transaction[client_fd] = false;
            watched_keys.erase(client_fd);
            watch_dirty.erase(client_fd);
            send_resp(client_fd, resp_simple_string("OK"));
        }

        // ── Lists ─────────────────────────────────────────────────────────────

        else if (cmd[0] == "RPUSH")
        {
            std::string key  = cmd[1];
            auto&       list = list_store[key];
            for (size_t i = 2; i < cmd.size(); i++)
                list.push_back(cmd[i]);
            int return_length = list.size();

            auto wait_it = blpop_waiters.find(key);
            while (wait_it != blpop_waiters.end() &&
                   !wait_it->second.empty() && !list.empty())
            {
                std::string value = list.front();
                list.erase(list.begin());
                wake_blpop_client(key, value);
                wait_it = blpop_waiters.find(key);
            }
            send_resp(client_fd, resp_integer(return_length));
        }

        else if (cmd[0] == "LPUSH")
        {
            std::string key  = cmd[1];
            auto&       list = list_store[key];
            for (size_t i = 2; i < cmd.size(); i++)
                list.insert(list.begin(), cmd[i]);
            send_resp(client_fd, resp_integer(list.size()));
        }

        else if (cmd[0] == "LRANGE")
        {
            std::string key  = cmd[1];
            int         start = std::stoi(cmd[2]);
            int         stop  = std::stoi(cmd[3]);
            auto        it    = list_store.find(key);

            if (it == list_store.end()) { send_resp(client_fd, "*0\r\n"); continue; }

            auto& list = it->second;
            int   n    = list.size();

            if (start < 0) { start = n + start; if (start < 0) start = 0; }
            if (stop  < 0) { stop  = n + stop;  if (stop  < 0) stop  = 0; }
            if (start >= n || start > stop) { send_resp(client_fd, "*0\r\n"); continue; }
            if (stop  >= n) stop = n - 1;

            std::vector<std::string> result;
            for (int i = start; i <= stop; i++)
                result.push_back(list[i]);
            send_resp(client_fd, resp_bulk_string_array(result));
        }

        else if (cmd[0] == "LLEN")
        {
            std::string key = cmd[1];
            auto        it  = list_store.find(key);
            send_resp(client_fd, resp_integer(it == list_store.end() ? 0 : (long long)it->second.size()));
        }

        else if (cmd[0] == "LPOP")
        {
            std::string key = cmd[1];
            auto        it  = list_store.find(key);

            if (it == list_store.end() || it->second.empty())
            { send_resp(client_fd, resp_null_bulk_string()); continue; }

            auto& list = it->second;

            if (cmd.size() == 2)
            {
                std::string value = list.front();
                list.erase(list.begin());
                send_resp(client_fd, resp_bulk_string(value));
                continue;
            }

            int count = std::stoi(cmd[2]);
            if (count > (int)list.size()) count = list.size();
            std::vector<std::string> removed;
            for (int i = 0; i < count; i++) { removed.push_back(list.front()); list.erase(list.begin()); }
            send_resp(client_fd, resp_bulk_string_array(removed));
        }

        else if (cmd[0] == "BLPOP")
        {
            std::string key            = cmd[1];
            double      timeout_seconds = std::stod(cmd[2]);
            long long   deadline_ms    = 0;

            if (timeout_seconds > 0)
                deadline_ms = current_time_ms() + static_cast<long long>(timeout_seconds * 1000);

            auto it = list_store.find(key);
            if (it != list_store.end() && !it->second.empty())
            {
                std::string value = it->second.front();
                it->second.erase(it->second.begin());
                send_resp(client_fd, resp_bulk_string_array({ key, value }));
                continue;
            }

            blpop_waiters[key].push_back({ client_fd, deadline_ms });

            if (deadline_ms != 0)
            {
                while (true)
                {
                    bool still_waiting = false;
                    auto wait_it = blpop_waiters.find(key);
                    if (wait_it != blpop_waiters.end())
                        for (const auto& w : wait_it->second)
                            if (w.fd == client_fd) { still_waiting = true; break; }

                    if (!still_waiting) break;

                    if (current_time_ms() >= deadline_ms)
                    {
                        auto& waiters = blpop_waiters[key];
                        waiters.erase(std::remove_if(waiters.begin(), waiters.end(),
                            [client_fd](const BlockedClient& b){ return b.fd == client_fd; }),
                            waiters.end());
                        send_resp(client_fd, "*-1\r\n");
                        break;
                    }
                    lock.unlock();
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    lock.lock();
                }
            }
            continue;
        }

        // ── Sorted sets ───────────────────────────────────────────────────────

        else if (cmd[0] == "ZADD")
        {
            std::string key    = cmd[1];
            double      score  = std::stod(cmd[2]);
            std::string member = cmd[3];
            auto&       zset   = zset_store[key];

            bool found = false;
            for (auto& entry : zset)
                if (entry.member == member) { entry.score = score; found = true; break; }
            if (!found) zset.push_back({ score, member });

            std::sort(zset.begin(), zset.end(), [](const ZSetEntry& a, const ZSetEntry& b){
                return a.score != b.score ? a.score < b.score : a.member < b.member; });
            send_resp(client_fd, resp_integer(found ? 0 : 1));
        }

        else if (cmd[0] == "ZRANK")
        {
            std::string key    = cmd[1];
            std::string member = cmd[2];
            auto        it     = zset_store.find(key);
            if (it == zset_store.end()) { send_resp(client_fd, resp_null_bulk_string()); continue; }

            bool found = false;
            for (size_t i = 0; i < it->second.size(); i++)
                if (it->second[i].member == member)
                { send_resp(client_fd, resp_integer(i)); found = true; break; }
            if (!found) send_resp(client_fd, resp_null_bulk_string());
        }

        else if (cmd[0] == "ZRANGE")
        {
            std::string key   = cmd[1];
            int         start = std::stoi(cmd[2]);
            int         stop  = std::stoi(cmd[3]);
            auto        it    = zset_store.find(key);

            if (it == zset_store.end()) { send_resp(client_fd, "*0\r\n"); continue; }
            auto& zset = it->second;
            int   n    = zset.size();

            if (start < 0) { start = n + start; if (start < 0) start = 0; }
            if (stop  < 0) { stop  = n + stop;  if (stop  < 0) stop  = 0; }
            if (start >= n || start > stop) { send_resp(client_fd, "*0\r\n"); continue; }
            if (stop  >= n) stop = n - 1;

            std::vector<std::string> members;
            for (int i = start; i <= stop; i++)
                members.push_back(zset[i].member);
            send_resp(client_fd, resp_bulk_string_array(members));
        }

        else if (cmd[0] == "ZCARD")
        {
            auto it = zset_store.find(cmd[1]);
            send_resp(client_fd, resp_integer(it == zset_store.end() ? 0 : (long long)it->second.size()));
        }

        else if (cmd[0] == "ZSCORE")
        {
            std::string key    = cmd[1];
            std::string member = cmd[2];
            auto        it     = zset_store.find(key);
            if (it == zset_store.end()) { send_resp(client_fd, resp_null_bulk_string()); continue; }

            bool found = false;
            for (const auto& entry : it->second)
                if (entry.member == member)
                { send_resp(client_fd, resp_bulk_string(score_to_string(entry.score))); found = true; break; }
            if (!found) send_resp(client_fd, resp_null_bulk_string());
        }

        else if (cmd[0] == "ZREM")
        {
            std::string key    = cmd[1];
            std::string member = cmd[2];
            auto        it     = zset_store.find(key);
            if (it == zset_store.end()) { send_resp(client_fd, resp_integer(0)); continue; }

            auto& zset     = it->second;
            auto  old_size = zset.size();
            zset.erase(std::remove_if(zset.begin(), zset.end(),
                [&member](const ZSetEntry& e){ return e.member == member; }), zset.end());
            send_resp(client_fd, resp_integer(old_size != zset.size() ? 1 : 0));
        }

        // ── Streams ───────────────────────────────────────────────────────────

        else if (cmd[0] == "XADD")
        {
            std::string key = cmd[1];
            std::string id  = cmd[2];

            if (id == "*")
            {
                long long ms  = current_time_ms();
                long long seq = 0;
                auto& stream  = stream_store[key];
                if (!stream.empty())
                {
                    auto [last_ms, last_seq] = parse_stream_id(stream.back().id);
                    if (last_ms == ms) seq = last_seq + 1;
                }
                id = std::to_string(ms) + "-" + std::to_string(seq);
            }
            else if (id.find("-*") != std::string::npos)
            {
                size_t    dash = id.find('-');
                long long ms   = std::stoll(id.substr(0, dash));
                long long seq  = 0;
                auto&     stream = stream_store[key];
                bool found_same_ms = false;
                long long last_seq_for_ms = -1;
                for (const auto& entry : stream)
                {
                    auto [entry_ms, entry_seq] = parse_stream_id(entry.id);
                    if (entry_ms == ms) { found_same_ms = true; last_seq_for_ms = entry_seq; }
                }
                seq = found_same_ms ? last_seq_for_ms + 1 : (ms == 0 ? 1 : 0);
                id  = std::to_string(ms) + "-" + std::to_string(seq);
            }

            auto [new_ms, new_seq] = parse_stream_id(id);
            if (new_ms == 0 && new_seq == 0)
            {
                send_resp(client_fd, resp_error("ERR The ID specified in XADD must be greater than 0-0"));
                continue;
            }

            auto& stream = stream_store[key];
            if (!stream.empty())
            {
                auto [last_ms, last_seq] = parse_stream_id(stream.back().id);
                bool valid = (new_ms > last_ms) || (new_ms == last_ms && new_seq > last_seq);
                if (!valid)
                {
                    send_resp(client_fd, resp_error("ERR The ID specified in XADD is equal or smaller than the target stream top item"));
                    continue;
                }
            }

            StreamEntry entry;
            entry.id = id;
            for (size_t i = 3; i + 1 < cmd.size(); i += 2)
                entry.fields.push_back({ cmd[i], cmd[i + 1] });
            stream.push_back(entry);
            send_resp(client_fd, resp_bulk_string(id));
        }

        else if (cmd[0] == "XRANGE")
        {
            std::string key   = cmd[1];
            std::string start = normalize_start_id(cmd[2]);
            std::string end   = normalize_end_id(cmd[3]);
            auto        it    = stream_store.find(key);

            if (it == stream_store.end()) { send_resp(client_fd, "*0\r\n"); continue; }

            int count = 0;
            for (const auto& entry : it->second)
                if (compare_ids(entry.id, start) >= 0 && compare_ids(entry.id, end) <= 0)
                    count++;

            std::string response = "*" + std::to_string(count) + "\r\n";
            for (const auto& entry : it->second)
            {
                if (compare_ids(entry.id, start) < 0 || compare_ids(entry.id, end) > 0) continue;
                response += "*2\r\n";
                response += resp_bulk_string(entry.id);
                response += "*" + std::to_string(entry.fields.size() * 2) + "\r\n";
                for (const auto& field : entry.fields)
                { response += resp_bulk_string(field.first); response += resp_bulk_string(field.second); }
            }
            send_resp(client_fd, response);
        }

        else if (cmd[0] == "XREAD")
        {
            bool blocking      = false;
            int  timeout_ms    = 0;
            int  streams_index = 1;

            if (cmd.size() >= 2 && to_upper(cmd[1]) == "BLOCK")
            {
                blocking      = true;
                timeout_ms    = std::stoi(cmd[2]);
                streams_index = 4;
            }
            else
            {
                streams_index = 2;
            }

            int stream_count = (cmd.size() - streams_index) / 2;

            std::vector<std::string> resolved_ids;
            for (int i = 0; i < stream_count; i++)
            {
                std::string key      = cmd[streams_index + i];
                std::string start_id = cmd[streams_index + stream_count + i];
                if (start_id == "$")
                {
                    auto it = stream_store.find(key);
                    start_id = (it != stream_store.end() && !it->second.empty())
                               ? it->second.back().id : "0-0";
                }
                resolved_ids.push_back(start_id);
            }

            auto build_multi_xread = [&]() -> std::string
            {
                std::vector<std::string> stream_responses;
                for (int i = 0; i < stream_count; i++)
                {
                    std::string key      = cmd[streams_index + i];
                    std::string start_id = resolved_ids[i];
                    auto        it       = stream_store.find(key);
                    if (it == stream_store.end()) continue;

                    std::vector<StreamEntry> matches;
                    for (const auto& entry : it->second)
                        if (compare_ids(entry.id, start_id) > 0)
                            matches.push_back(entry);
                    if (matches.empty()) continue;

                    std::string sr = "*2\r\n";
                    sr += resp_bulk_string(key);
                    sr += "*" + std::to_string(matches.size()) + "\r\n";
                    for (const auto& entry : matches)
                    {
                        sr += "*2\r\n";
                        sr += resp_bulk_string(entry.id);
                        sr += "*" + std::to_string(entry.fields.size() * 2) + "\r\n";
                        for (const auto& field : entry.fields)
                        { sr += resp_bulk_string(field.first); sr += resp_bulk_string(field.second); }
                    }
                    stream_responses.push_back(sr);
                }
                if (stream_responses.empty()) return "";
                std::string response = "*" + std::to_string(stream_responses.size()) + "\r\n";
                for (const auto& sr : stream_responses) response += sr;
                return response;
            };

            std::string response = build_multi_xread();
            if (!response.empty()) { send_resp(client_fd, response); continue; }

            if (blocking)
            {
                auto deadline = std::chrono::steady_clock::now()
                              + std::chrono::milliseconds(timeout_ms);
                bool sent = false;
                while (timeout_ms == 0 || std::chrono::steady_clock::now() < deadline)
                {
                    response = build_multi_xread();
                    if (!response.empty()) { send_resp(client_fd, response); sent = true; break; }
                    lock.unlock();
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    lock.lock();
                }
                if (!sent) send_resp(client_fd, "*-1\r\n");
                continue;
            }
            send_resp(client_fd, "*0\r\n");
        }

        // ── Geo ───────────────────────────────────────────────────────────────

        else if (cmd[0] == "GEOADD")
        {
            std::string key       = cmd[1];
            double      longitude = std::stod(cmd[2]);
            double      latitude  = std::stod(cmd[3]);
            std::string member    = cmd[4];

            if (longitude < -180.0 || longitude > 180.0 ||
                latitude  < -85.05112878 || latitude > 85.05112878)
            {
                send_resp(client_fd, resp_error("ERR invalid longitude,latitude pair"));
                continue;
            }

            uint64_t    geo_score = geo_encode(latitude, longitude);
            auto&       zset      = zset_store[key];
            bool        found     = false;
            for (auto& entry : zset)
                if (entry.member == member) { entry.score = static_cast<double>(geo_score); found = true; break; }
            if (!found) zset.push_back({ static_cast<double>(geo_score), member });

            std::sort(zset.begin(), zset.end(), [](const ZSetEntry& a, const ZSetEntry& b){
                return a.score != b.score ? a.score < b.score : a.member < b.member; });
            send_resp(client_fd, resp_integer(found ? 0 : 1));
        }

        else if (cmd[0] == "GEOPOS")
        {
            std::string key          = cmd[1];
            int         member_count = cmd.size() - 2;
            std::string response     = "*" + std::to_string(member_count) + "\r\n";
            auto        zset_it      = zset_store.find(key);

            for (int i = 2; i < (int)cmd.size(); i++)
            {
                std::string member = cmd[i];
                bool        found  = false;
                if (zset_it != zset_store.end())
                    for (const auto& entry : zset_it->second)
                        if (entry.member == member) { found = true; break; }

                if (found)
                {
                    for (const auto& entry : zset_it->second)
                        if (entry.member == member)
                        {
                            Coordinates coords = geo_decode(static_cast<uint64_t>(entry.score));
                            response += "*2\r\n";
                            response += resp_bulk_string(double_to_string(coords.longitude));
                            response += resp_bulk_string(double_to_string(coords.latitude));
                            break;
                        }
                }
                else
                {
                    response += "*-1\r\n";
                }
            }
            send_resp(client_fd, response);
        }

        else if (cmd[0] == "GEODIST")
        {
            std::string key     = cmd[1];
            std::string member1 = cmd[2];
            std::string member2 = cmd[3];
            auto        it      = zset_store.find(key);

            if (it == zset_store.end()) { send_resp(client_fd, resp_null_bulk_string()); continue; }

            bool        found1 = false, found2 = false;
            Coordinates coord1, coord2;
            for (const auto& entry : it->second)
            {
                if (entry.member == member1) { coord1 = geo_decode(static_cast<uint64_t>(entry.score)); found1 = true; }
                if (entry.member == member2) { coord2 = geo_decode(static_cast<uint64_t>(entry.score)); found2 = true; }
            }
            if (!found1 || !found2) { send_resp(client_fd, resp_null_bulk_string()); continue; }

            double distance = haversine_distance(coord1.latitude, coord1.longitude,
                                                 coord2.latitude, coord2.longitude);
            send_resp(client_fd, resp_bulk_string(distance_to_string(distance)));
        }

        else if (cmd[0] == "GEOSEARCH")
        {
            std::string key            = cmd[1];
            double      center_lon     = std::stod(cmd[3]);
            double      center_lat     = std::stod(cmd[4]);
            double      radius         = std::stod(cmd[6]);
            std::string unit           = cmd[7];
            double      radius_meters  = radius_in_meters(radius, unit);
            auto        it             = zset_store.find(key);

            if (it == zset_store.end()) { send_resp(client_fd, "*0\r\n"); continue; }

            std::vector<std::string> matches;
            for (const auto& entry : it->second)
            {
                Coordinates coords = geo_decode(static_cast<uint64_t>(entry.score));
                double dist = haversine_distance(center_lat, center_lon, coords.latitude, coords.longitude);
                if (dist <= radius_meters) matches.push_back(entry.member);
            }
            send_resp(client_fd, resp_bulk_string_array(matches));
        }

        // ── Pub/sub ───────────────────────────────────────────────────────────

        else if (cmd[0] == "SUBSCRIBE")
        {
            subscribed_mode[client_fd] = true;
            std::string channel        = cmd[1];
            auto&       subscriptions  = client_subscriptions[client_fd];

            if (!subscriptions.count(channel))
            {
                subscriptions.insert(channel);
                channel_subscribers[channel].push_back(client_fd);
            }

            std::string response = "*3\r\n";
            response += resp_bulk_string("subscribe");
            response += resp_bulk_string(channel);
            response += resp_integer(subscriptions.size());
            send_resp(client_fd, response);
        }

        else if (cmd[0] == "PUBLISH")
        {
            std::string channel  = cmd[1];
            std::string message  = cmd[2];
            auto        it       = channel_subscribers.find(channel);
            int         sub_count = 0;

            if (it != channel_subscribers.end())
            {
                sub_count = it->second.size();
                std::string msg = resp_pubsub_message(channel, message);
                for (int fd : it->second) send_resp(fd, msg);
            }
            send_resp(client_fd, resp_integer(sub_count));
        }

        else if (cmd[0] == "UNSUBSCRIBE")
        {
            std::string channel       = cmd[1];
            auto&       subscriptions = client_subscriptions[client_fd];
            auto        sub_it        = subscriptions.find(channel);

            if (sub_it != subscriptions.end())
            {
                subscriptions.erase(sub_it);
                auto chan_it = channel_subscribers.find(channel);
                if (chan_it != channel_subscribers.end())
                {
                    auto& subscribers = chan_it->second;
                    subscribers.erase(std::remove(subscribers.begin(), subscribers.end(), client_fd), subscribers.end());
                }
            }

            int remaining = subscriptions.size();
            send_resp(client_fd, resp_unsubscribe(channel, remaining));
            if (remaining == 0) subscribed_mode[client_fd] = false;
        }

        // ── ACL / Auth ────────────────────────────────────────────────────────

        else if (cmd[0] == "ACL")
        {
            if (cmd[1] == "WHOAMI")
            {
                send_resp(client_fd, resp_bulk_string("default"));
            }
            else if (cmd[1] == "GETUSER")
            {
                std::string response = "*4\r\n";
                response += resp_bulk_string("flags");
                if (default_user_nopass)
                    response += resp_bulk_string_array({ "nopass" });
                else
                    response += "*0\r\n";
                response += resp_bulk_string("passwords");
                response += resp_bulk_string_array(default_user_passwords);
                send_resp(client_fd, response);
            }
            else if (cmd[1] == "SETUSER")
            {
                if (cmd[2] == "default")
                {
                    for (size_t i = 3; i < cmd.size(); i++)
                        if (!cmd[i].empty() && cmd[i][0] == '>')
                        {
                            default_user_passwords.clear();
                            default_user_passwords.push_back(sha256(cmd[i].substr(1)));
                            default_user_nopass = false;
                        }
                    send_resp(client_fd, resp_simple_string("OK"));
                }
            }
        }

        else if (cmd[0] == "WATCH")
        {
            if (in_transaction[client_fd])
            {
                send_resp(client_fd, resp_error("ERR WATCH inside MULTI is not allowed"));
                continue;
            }
            for (size_t i = 1; i < cmd.size(); i++)
            {
                watched_keys[client_fd].insert(cmd[i]);

                watched_versions[client_fd][cmd[i]]
                    = key_versions[cmd[i]];
            }
            send_resp(client_fd, resp_simple_string("OK"));
        }

        else if (cmd[0] == "UNWATCH")
        {
            watched_keys.erase(client_fd);
            watch_dirty.erase(client_fd);
            send_resp(client_fd, resp_simple_string("OK"));
        }

        else if (cmd[0] == "AUTH")
        {
            std::string hash  = sha256(cmd[2]);
            bool        valid = false;
            for (const auto& stored : default_user_passwords)
                if (stored == hash) { valid = true; break; }

            if (valid)
            {
                authenticated_clients[client_fd] = true;
                send_resp(client_fd, resp_simple_string("OK"));
            }
            else
            {
                send_resp(client_fd, resp_error("WRONGPASS invalid username-password pair or user is disabled"));
            }
        }
    }

    // ── Cleanup on disconnect ─────────────────────────────────────────────────

    for (auto& [key, waiters] : blpop_waiters)
        waiters.erase(std::remove_if(waiters.begin(), waiters.end(),
            [client_fd](const BlockedClient& b){ return b.fd == client_fd; }), waiters.end());

    for (auto& [channel, subscribers] : channel_subscribers)
        subscribers.erase(std::remove(subscribers.begin(), subscribers.end(), client_fd), subscribers.end());

    transaction_queue.erase(client_fd);
    in_transaction.erase(client_fd);
    watched_keys.erase(client_fd);
    watch_dirty.erase(client_fd);
    watched_versions.erase(client_fd);
    client_subscriptions.erase(client_fd);
    subscribed_mode.erase(client_fd);
    authenticated_clients.erase(client_fd);
    close(client_fd);
}