#include "replication.h"
#include "store.h"
#include "resp.h"
#include "utils.h"
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <cstring>
#include <string>

void apply_replica_command(const std::vector<std::string>& parts)
{
    if (parts.empty()) return;

    std::string cmd_name = to_upper(parts[0]);

    if (cmd_name == "SET" && parts.size() >= 3)
    {
        std::string key   = parts[1];
        std::string value = parts[2];
        kv_store[key] = value;

        if (parts.size() >= 5)
        {
            std::string opt = to_upper(parts[3]);
            if (opt == "PX")
                expiry_store[key] = current_time_ms() + std::stoll(parts[4]);
            else if (opt == "EX")
                expiry_store[key] = current_time_ms() + std::stoll(parts[4]) * 1000;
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
    if (master_fd < 0) return;

    sockaddr_in master_addr{};
    master_addr.sin_family = AF_INET;
    master_addr.sin_port   = htons(master_port);

    std::string host = (master_host == "localhost") ? "127.0.0.1" : master_host;
    inet_pton(AF_INET, host.c_str(), &master_addr.sin_addr);

    if (connect(master_fd, (sockaddr*)&master_addr, sizeof(master_addr)) < 0)
    {
        close(master_fd);
        return;
    }

    char buffer[4096];

    // Handshake
    send_resp(master_fd, "*1\r\n$4\r\nPING\r\n");
    recv(master_fd, buffer, sizeof(buffer), 0);

    send_resp(master_fd, resp_array({ "REPLCONF", "listening-port", std::to_string(server_port) }));
    recv(master_fd, buffer, sizeof(buffer), 0);

    send_resp(master_fd, resp_array({ "REPLCONF", "capa", "psync2" }));
    recv(master_fd, buffer, sizeof(buffer), 0);

    send_resp(master_fd, resp_array({ "PSYNC", "?", "-1" }));

    // Consume FULLRESYNC + RDB
    std::string incoming;
    bool rdb_consumed = false;

    while (!rdb_consumed)
    {
        memset(buffer, 0, sizeof(buffer));
        ssize_t n = recv(master_fd, buffer, sizeof(buffer), 0);
        if (n <= 0) return;
        incoming.append(buffer, n);

        size_t dollar = incoming.find('$');
        if (dollar == std::string::npos) continue;
        size_t hdr_end = incoming.find("\r\n", dollar);
        if (hdr_end == std::string::npos) continue;

        int    rdb_len   = std::stoi(incoming.substr(dollar + 1, hdr_end - dollar - 1));
        size_t rdb_start = hdr_end + 2;

        if (incoming.size() >= rdb_start + (size_t)rdb_len)
        {
            incoming.erase(0, rdb_start + rdb_len);
            rdb_consumed = true;
        }
    }

    // Propagation loop
    while (true)
    {
        while (true)
        {
            if (incoming.empty() || incoming[0] != '*') break;

            size_t first_crlf = incoming.find("\r\n");
            if (first_crlf == std::string::npos) break;

            int    num_args = std::stoi(incoming.substr(1, first_crlf - 1));
            size_t pos      = first_crlf + 2;

            std::vector<std::string> parts;
            bool complete = true;

            for (int i = 0; i < num_args; i++)
            {
                if (pos >= incoming.size() || incoming[pos] != '$') { complete = false; break; }
                size_t len_end = incoming.find("\r\n", pos);
                if (len_end == std::string::npos) { complete = false; break; }

                int    bulk_len   = std::stoi(incoming.substr(pos + 1, len_end - pos - 1));
                size_t data_start = len_end + 2;

                if (data_start + (size_t)bulk_len + 2 > incoming.size()) { complete = false; break; }

                parts.push_back(incoming.substr(data_start, bulk_len));
                pos = data_start + bulk_len + 2;
            }

            if (!complete) break;
            incoming.erase(0, pos);

            if (parts.size() >= 3)
            {
                std::string cmd    = to_upper(parts[0]);
                std::string subcmd = to_upper(parts[1]);

                if (cmd == "REPLCONF" && subcmd == "GETACK" && parts[2] == "*")
                {
                    send_resp(master_fd,
                        resp_array({ "REPLCONF", "ACK", std::to_string(replica_offset) }));
                    replica_offset += pos;
                    continue;
                }
            }

            apply_replica_command(parts);
            replica_offset += pos;
        }

        memset(buffer, 0, sizeof(buffer));
        ssize_t n = recv(master_fd, buffer, sizeof(buffer), 0);
        if (n <= 0) break;
        incoming.append(buffer, n);
    }
}