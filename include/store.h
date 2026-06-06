#pragma once
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <mutex>

struct StreamEntry
{
    std::string id;
    std::vector<std::pair<std::string,std::string>> fields;
};

struct BlockedClient
{
    int fd;
    long long deadline_ms;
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

// Key-value and expiry
extern std::unordered_map<std::string, std::string>    kv_store;
extern std::unordered_map<std::string, long long>      expiry_store;

// Lists
extern std::unordered_map<std::string, std::vector<std::string>>     list_store;
extern std::unordered_map<std::string, std::vector<BlockedClient>>   blpop_waiters;

// Sorted sets
extern std::unordered_map<std::string, std::vector<ZSetEntry>>       zset_store;

// Streams
extern std::unordered_map<std::string, std::vector<StreamEntry>>     stream_store;

// Pub/sub
extern std::unordered_map<std::string, std::vector<int>>             channel_subscribers;
extern std::unordered_map<int, std::unordered_set<std::string>>      client_subscriptions;
extern std::unordered_map<int, bool>                                 subscribed_mode;

// Transactions
extern std::unordered_map<int, bool>                                     in_transaction;
extern std::unordered_map<int, std::vector<std::vector<std::string>>>    transaction_queue;
extern std::unordered_map<int, std::unordered_set<std::string>>          watched_keys;
extern std::unordered_map<int, bool>                                     watch_dirty;

// Auth
extern std::unordered_map<int, bool>         authenticated_clients;
extern std::vector<std::string>              default_user_passwords;
extern bool                                  default_user_nopass;

// Replication
extern std::vector<int>                      replica_fds;
extern std::unordered_map<int, long long>    replica_offsets;
extern long long                             replica_offset;
extern long long                             master_repl_offset;
extern bool                                  is_replica;
extern std::string                           master_replid;
extern std::string                           master_host;
extern int                                   master_port;

// Server config
extern std::string  redis_dir;
extern std::string  redis_dbfilename;
extern int          server_port;

extern std::mutex global_mutex;

extern std::string appendonly;
extern std::string appenddirname;
extern std::string appendfilename;
extern std::string appendfsync;
extern std::string active_aof_file;
extern std::string active_aof_path;

extern std::unordered_map<std::string, long long> key_versions;
extern std::unordered_map<int,
    std::unordered_map<std::string, long long>> watched_versions;