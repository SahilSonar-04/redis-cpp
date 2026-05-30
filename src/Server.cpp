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

std::unordered_map<std::string, std::string> kv_store;
std::unordered_map<std::string, long long> expiry_store;

std::string redis_dir;
std::string redis_dbfilename;
std::string master_host;
std::string master_replid =
    "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
const std::string empty_rdb =
    "\x52\x45\x44\x49\x53\x30\x30\x31\x31\xfa\x09\x72\x65\x64\x69\x73"
    "\x2d\x76\x65\x72\x06\x37\x2e\x32\x2e\x30\xfa\x0a\x72\x65\x64\x69"
    "\x73\x2d\x62\x69\x74\x73\xc0\x40\xfa\x05\x63\x74\x69\x6d\x65\xc2"
    "\x6d\x08\xbc\x65\xfa\x08\x75\x73\x65\x64\x2d\x6d\x65\x6d\xc2\xb0"
    "\xc4\x10\x00\xfa\x08\x61\x6f\x66\x2d\x62\x61\x73\x65\xc0\x00\xff"
    "\xf0\x6e\x3b\xfe\xc0\xff\x5a\xa2";

long long master_repl_offset = 0;
bool is_replica = false;
int master_port = 6379;
int server_port = 6379;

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
            i += 3; // skip hash table size bytes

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

void handle_client(int client_fd)
{
  while (true)
  {
    char buffer[1024] = {0};

    ssize_t bytes_received =
        recv(client_fd, buffer, sizeof(buffer), 0);

    if (bytes_received <= 0)
      break;

    std::string request(buffer, bytes_received);

    std::vector<std::string> cmd =
        parse_resp(request);

    if (cmd.empty())
      continue;

    if (cmd[0] == "PING")
    {
      std::string response = "+PONG\r\n";
      send(client_fd,
           response.c_str(),
           response.size(),
           0);
    }
    else if (cmd[0] == "ECHO")
    {
      std::string argument = cmd[1];

      std::string response =
          "$" +
          std::to_string(argument.size()) +
          "\r\n" +
          argument +
          "\r\n";

      send(client_fd,
           response.c_str(),
           response.size(),
           0);
    }
    else if (cmd[0] == "SET")
    {
      std::string key = cmd[1];
      std::string value = cmd[2];

      kv_store[key] = value;

      if (cmd.size() >= 5)
      {
        std::string option = cmd[3];

        if (option == "PX" ||
            option == "px" ||
            option == "Px" ||
            option == "pX")
        {
          long long ttl =
              std::stoll(cmd[4]);

          expiry_store[key] =
              current_time_ms() + ttl;
        }
      }
      std::string response = "+OK\r\n";

      send(client_fd,
           response.c_str(),
           response.size(),
           0);
    }

    else if (cmd[0] == "GET")
    {
      std::string key = cmd[1];

      auto exp_it = expiry_store.find(key);

      if (exp_it != expiry_store.end())
      {
        if (current_time_ms() >= exp_it->second)
        {
          kv_store.erase(key);
          expiry_store.erase(key);
        }
      }
      auto it = kv_store.find(key);

      if (it == kv_store.end())
      {
        std::string response = "$-1\r\n";

        send(client_fd,
             response.c_str(),
             response.size(),
             0);
      }
      else
      {
        std::string value = it->second;

        std::string response =
            "$" +
            std::to_string(value.size()) +
            "\r\n" +
            value +
            "\r\n";

        send(client_fd,
             response.c_str(),
             response.size(),
             0);
      }
    }
    else if (cmd[0] == "CONFIG")
    {
      if (cmd.size() >= 3 &&
          cmd[1] == "GET")
      {
        std::string parameter = cmd[2];
        std::string value;

        if (parameter == "dir")
        {
          value = redis_dir;
        }
        else if (parameter == "dbfilename")
        {
          value = redis_dbfilename;
        }

        std::string response =
            std::string("*2\r\n") +
            "$" +
            std::to_string(parameter.size()) +
            "\r\n" +
            parameter +
            "\r\n" +
            "$" +
            std::to_string(value.size()) +
            "\r\n" +
            value +
            "\r\n";

        send(client_fd,
             response.c_str(),
             response.size(),
             0);
      }
    }
    else if(cmd[0] == "KEYS")
    {
        if(cmd.size() >= 2 &&
          cmd[1] == "*")
        {
            std::string response =
                "*" +
                std::to_string(kv_store.size()) +
                "\r\n";

            for(auto& pair : kv_store)
            {
                response +=
                    "$" +
                    std::to_string(pair.first.size()) +
                    "\r\n" +
                    pair.first +
                    "\r\n";
            }

            send(client_fd,
                response.c_str(),
                response.size(),
                0);
        }
    }
    else if(cmd[0] == "INFO")
    {
        if(cmd.size() >= 2 &&
          cmd[1] == "replication")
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
                  "master_replid:" +
                  master_replid +
                  "\r\n"
                  "master_repl_offset:" +
                  std::to_string(master_repl_offset);
            }

            std::string response =
                "$" +
                std::to_string(info.size()) +
                "\r\n" +
                info +
                "\r\n";

            send(client_fd,
                response.c_str(),
                response.size(),
                0);
        }
    }
    else if(cmd[0] == "REPLCONF")
    {
        std::string response = "+OK\r\n";

        send(client_fd,
            response.c_str(),
            response.size(),
            0);
    }
    else if(cmd[0] == "PSYNC")
    {
        std::string response =
            "+FULLRESYNC " +
            master_replid +
            " 0\r\n";

        send(client_fd,
            response.c_str(),
            response.size(),
            0);
        
        std::cerr << "RDB size = "
          << empty_rdb.size()
          << std::endl;
          
        std::string header =
            "$" +
            std::to_string(empty_rdb.size()) +
            "\r\n";

        send(client_fd,
            header.c_str(),
            header.size(),
            0);

        send(client_fd,
          header.c_str(),
          header.size(),
          0);

      size_t sent = 0;

      while(sent < empty_rdb.size())
      {
          ssize_t n =
              send(client_fd,
                  empty_rdb.data() + sent,
                  empty_rdb.size() - sent,
                  0);

          if(n <= 0)
              break;

          sent += n;
      }
    }
  }

  close(client_fd);
}

void connect_to_master()
{
    int master_fd =
        socket(AF_INET, SOCK_STREAM, 0);

    if(master_fd < 0)
        return;

    sockaddr_in master_addr{};

    master_addr.sin_family = AF_INET;
    master_addr.sin_port = htons(master_port);

    if(master_host == "localhost")
    {
        master_host = "127.0.0.1";
    }

    inet_pton(
        AF_INET,
        master_host.c_str(),
        &master_addr.sin_addr
    );

    if(connect(master_fd,
               (sockaddr*)&master_addr,
               sizeof(master_addr)) < 0)
    {
        close(master_fd);
        return;
    }

    char buffer[1024] = {0};

    // PING
    std::string ping =
        "*1\r\n"
        "$4\r\n"
        "PING\r\n";

    send(master_fd,
         ping.c_str(),
         ping.size(),
         0);

    recv(master_fd,
         buffer,
         sizeof(buffer),
         0);

    // REPLCONF listening-port <PORT>
    std::string replconf_port =
        "*3\r\n"
        "$8\r\n"
        "REPLCONF\r\n"
        "$14\r\n"
        "listening-port\r\n"
        "$" +
        std::to_string(
            std::to_string(server_port).size()) +
        "\r\n" +
        std::to_string(server_port) +
        "\r\n";

    send(master_fd,
         replconf_port.c_str(),
         replconf_port.size(),
         0);

    recv(master_fd,
         buffer,
         sizeof(buffer),
         0);

    // REPLCONF capa psync2
    std::string replconf_capa =
        "*3\r\n"
        "$8\r\n"
        "REPLCONF\r\n"
        "$4\r\n"
        "capa\r\n"
        "$6\r\n"
        "psync2\r\n";

    send(master_fd,
         replconf_capa.c_str(),
         replconf_capa.size(),
         0);

    recv(master_fd,
         buffer,
         sizeof(buffer),
         0);

    // PSYNC ? -1
    std::string psync =
        "*3\r\n"
        "$5\r\n"
        "PSYNC\r\n"
        "$1\r\n"
        "?\r\n"
        "$2\r\n"
        "-1\r\n";

    send(master_fd,
        psync.c_str(),
        psync.size(),
        0);

    // receive FULLRESYNC response
    memset(buffer, 0, sizeof(buffer));

    recv(master_fd,
        buffer,
        sizeof(buffer),
        0);
}

int main(int argc, char **argv)
{

  for (int i = 1; i < argc; i++)
  {
    std::string arg = argv[i];

    if (arg == "--dir" && i + 1 < argc)
    {
      redis_dir = argv[++i];
    }
    else if (arg == "--dbfilename" && i + 1 < argc)
    {
      redis_dbfilename = argv[++i];
    }
    else if (arg == "--port" && i + 1 < argc)
    {
        server_port = std::stoi(argv[++i]);
    }
    else if(arg == "--replicaof" && i + 1 < argc)
    {
        is_replica = true;
        std::string replica_arg = argv[++i];
        size_t space_pos = replica_arg.find(' ');

        if(space_pos != std::string::npos)
        {
            master_host =
                replica_arg.substr(0, space_pos);

            master_port =
                std::stoi(
                    replica_arg.substr(space_pos + 1)
                );
        }
    }
  }

  load_rdb();
  if(is_replica)
  {
      connect_to_master();
  }
  // Flush after every std::cout / std::cerr
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0)
  {
    std::cerr << "Failed to create server socket\n";
    return 1;
  }

  // Since the tester restarts your program quite often, setting SO_REUSEADDR
  // ensures that we don't run into 'Address already in use' errors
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
    std::thread(handle_client, client_fd).detach(); // Handle each client in a new thread
  }

  close(server_fd);
  return 0;
}
