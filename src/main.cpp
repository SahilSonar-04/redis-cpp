#include "store.h"
#include "server.h"
#include "persistence.h"
#include "replication.h"

#include <iostream>
#include <thread>
#include <fstream>
#include <filesystem>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>

int main(int argc, char** argv)
{
    char cwd[4096];
    getcwd(cwd, sizeof(cwd));
    redis_dir = cwd;

    for (int i = 1; i < argc; i++)
    {
        std::string arg = argv[i];

        if (arg == "--dir" && i + 1 < argc)
            redis_dir = argv[++i];

        else if (arg == "--dbfilename" && i + 1 < argc)
            redis_dbfilename = argv[++i];

        else if (arg == "--appendonly" && i + 1 < argc)
            appendonly = argv[++i];

        else if (arg == "--appenddirname" && i + 1 < argc)
            appenddirname = argv[++i];

        else if (arg == "--appendfilename" && i + 1 < argc)
            appendfilename = argv[++i];

        else if (arg == "--appendfsync" && i + 1 < argc)
            appendfsync = argv[++i];

        else if (arg == "--port" && i + 1 < argc)
            server_port = std::stoi(argv[++i]);

        else if (arg == "--replicaof" && i + 1 < argc)
        {
            is_replica = true;
            std::string replica_arg = argv[++i];
            size_t space_pos = replica_arg.find(' ');

            if (space_pos != std::string::npos)
            {
                master_host = replica_arg.substr(0, space_pos);
                master_port = std::stoi(replica_arg.substr(space_pos + 1));
            }
        }
    }

    if (appendonly == "yes")
    {
        std::string aof_dir =
            redis_dir + "/" + appenddirname;

        std::filesystem::create_directories(aof_dir);

        std::string manifest_file =
            aof_dir + "/" +
            appendfilename +
            ".manifest";

        // Create manifest if it doesn't exist
        if (!std::filesystem::exists(manifest_file))
        {
            std::ofstream manifest(manifest_file);

            manifest << "file "
                    << appendfilename
                    << ".1.incr.aof "
                    << "seq 1 "
                    << "type i\n";
        }

        // Read manifest to find active incremental AOF
        active_aof_file.clear();

        {
            std::ifstream manifest(manifest_file);

            std::string token;

            while (manifest >> token)
            {
                if (token == "file")
                {
                    manifest >> active_aof_file;
                }
            }
        }

        // Fallback (shouldn't happen)
        if (active_aof_file.empty())
        {
            active_aof_file =
                appendfilename + ".1.incr.aof";
        }

        active_aof_path =
            aof_dir + "/" + active_aof_file;

        // Create active AOF file if missing
        std::ofstream(
            active_aof_path,
            std::ios::app
        );
    }

    load_rdb();
    load_aof();

    if (is_replica)
        std::thread(connect_to_master).detach();

    std::cout << std::unitbuf;
    std::cerr << std::unitbuf;

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) { std::cerr << "Failed to create server socket\n"; return 1; }

    int reuse = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in server_addr{};
    server_addr.sin_family      = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port        = htons(server_port);

    if (bind(server_fd, (sockaddr*)&server_addr, sizeof(server_addr)) != 0)
    { std::cerr << "Failed to bind to port " << server_port << "\n"; return 1; }

    if (listen(server_fd, 5) != 0)
    { std::cerr << "listen failed\n"; return 1; }

    std::cout << "Waiting for a client to connect...\n";

    while (true)
    {
        sockaddr_in client_addr{};
        socklen_t   client_addr_len = sizeof(client_addr);
        int         client_fd = accept(server_fd, (sockaddr*)&client_addr, &client_addr_len);
        if (client_fd < 0) { std::cerr << "accept failed\n"; continue; }
        std::cout << "Client connected\n";
        std::thread(handle_client, client_fd).detach();
    }

    close(server_fd);
    return 0;
}