#pragma once
#include <string>
#include <vector>

// Executes a command and returns a RESP-encoded response string.
// Pass the raw request bytes only for write commands that must be
// forwarded to replicas (SET). Leave empty for all other commands.
std::string execute_command(const std::vector<std::string>& cmd,
                            const std::string& request = "");

// Unblocks the first BLPOP waiter on `key` with the popped `value`.
void wake_blpop_client(const std::string& key, const std::string& value);