#include "persistence.h"
#include "store.h"
#include "utils.h"
#include "resp.h"
#include "commands.h"
#include <fstream>
#include <vector>
#include <sstream>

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

void load_rdb()
{
    if (redis_dir.empty() || redis_dbfilename.empty())
        return;

    std::string path = redis_dir + "/" + redis_dbfilename;
    std::ifstream file(path, std::ios::binary);
    if (!file.is_open()) return;

    std::vector<unsigned char> data(
        (std::istreambuf_iterator<char>(file)),
        std::istreambuf_iterator<char>());

    for (size_t i = 0; i < data.size(); i++)
    {
        if (data[i] != 0xFB) continue;

        i += 3;
        while (i < data.size())
        {
            if (data[i] == 0xFF) return;

            long long expiry = -1;

            if (data[i] == 0xFC)
            {
                expiry = 0;
                for (int b = 0; b < 8; b++)
                    expiry |= ((long long)data[i + 1 + b]) << (8 * b);
                i += 9;
            }
            else if (data[i] == 0xFD)
            {
                long long seconds = 0;
                for (int b = 0; b < 4; b++)
                    seconds |= ((long long)data[i + 1 + b]) << (8 * b);
                expiry = seconds * 1000;
                i += 5;
            }

            if (data[i] != 0x00) { i++; continue; }

            int key_len   = data[i + 1];
            std::string key(data.begin() + i + 2, data.begin() + i + 2 + key_len);

            int val_len   = data[i + 2 + key_len];
            std::string value(data.begin() + i + 3 + key_len,
                              data.begin() + i + 3 + key_len + val_len);

            kv_store[key] = value;
            if (expiry != -1) expiry_store[key] = expiry;

            i += 3 + key_len + val_len - 1;
        }
    }
}

void load_aof()
{
    if (appendonly != "yes") return;
    if (appenddirname.empty() || appendfilename.empty()) return;

    std::string aof_dir      = redis_dir + "/" + appenddirname;
    std::string manifest_path = aof_dir + "/" + appendfilename + ".manifest";

    std::ifstream manifest(manifest_path);
    if (!manifest.is_open()) return;

    // Find the incremental file (type i) from the manifest
    std::string incr_file;
    std::string token;
    while (manifest >> token)
    {
        if (token == "file")
        {
            std::string fname;
            manifest >> fname;
            // Check if type is 'i' — read ahead for "type i"
            std::string seq_kw, seq_val, type_kw, type_val;
            manifest >> seq_kw >> seq_val >> type_kw >> type_val;
            if (type_val == "i")
                incr_file = fname;
        }
    }

    if (incr_file.empty()) return;

    std::string aof_path = aof_dir + "/" + incr_file;
    std::ifstream aof(aof_path);
    if (!aof.is_open()) return;

    std::string content(
        (std::istreambuf_iterator<char>(aof)),
        std::istreambuf_iterator<char>());

    // Parse and replay all RESP commands in the file
    size_t pos = 0;
    while (pos < content.size())
    {
        if (content[pos] != '*') break;

        size_t arr_end = content.find("\r\n", pos);
        if (arr_end == std::string::npos) break;

        int num_args = std::stoi(content.substr(pos + 1, arr_end - pos - 1));
        pos = arr_end + 2;

        std::vector<std::string> parts;
        bool complete = true;

        for (int i = 0; i < num_args; i++)
        {
            if (pos >= content.size() || content[pos] != '$') { complete = false; break; }
            size_t len_end = content.find("\r\n", pos);
            if (len_end == std::string::npos) { complete = false; break; }

            int bulk_len = std::stoi(content.substr(pos + 1, len_end - pos - 1));
            size_t data_start = len_end + 2;

            if (data_start + bulk_len + 2 > content.size()) { complete = false; break; }

            parts.push_back(content.substr(data_start, bulk_len));
            pos = data_start + bulk_len + 2;
        }

        if (!complete || parts.empty()) break;

        execute_command(parts);
    }
}