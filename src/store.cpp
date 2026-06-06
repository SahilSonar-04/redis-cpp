#include "store.h"

std::mutex global_mutex;

std::unordered_map<std::string, std::string>    kv_store;
std::unordered_map<std::string, long long>      expiry_store;

std::unordered_map<std::string, std::vector<std::string>>     list_store;
std::unordered_map<std::string, std::vector<BlockedClient>>   blpop_waiters;

std::unordered_map<std::string, std::vector<ZSetEntry>>       zset_store;

std::unordered_map<std::string, std::vector<StreamEntry>>     stream_store;

std::unordered_map<std::string, std::vector<int>>             channel_subscribers;
std::unordered_map<int, std::unordered_set<std::string>>      client_subscriptions;
std::unordered_map<int, bool>                                 subscribed_mode;

std::unordered_map<int, bool>                                     in_transaction;
std::unordered_map<int, std::vector<std::vector<std::string>>>    transaction_queue;
std::unordered_map<int, std::unordered_set<std::string>>          watched_keys;
std::unordered_map<int, bool>                                     watch_dirty;

std::unordered_map<int, bool>         authenticated_clients;
std::vector<std::string>              default_user_passwords;
bool                                  default_user_nopass = true;

std::vector<int>                      replica_fds;
std::unordered_map<int, long long>    replica_offsets;
long long                             replica_offset      = 0;
long long                             master_repl_offset  = 0;
bool                                  is_replica          = false;
std::string                           master_replid       = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
std::string                           master_host;
int                                   master_port         = 6379;

std::string  redis_dir;
std::string  redis_dbfilename;
int          server_port = 6379;

std::string appendonly     = "no";
std::string appenddirname  = "appendonlydir";
std::string appendfilename = "appendonly.aof";
std::string appendfsync    = "everysec";
std::string active_aof_file;
std::string active_aof_path;

std::unordered_map<std::string, long long> key_versions;

std::unordered_map<
    int,
    std::unordered_map<std::string,long long>
> watched_versions;