// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/iostats_context.h>
#include <rocksdb/perf_context.h>
#include <rocksdb/perf_level.h>
#include <rocksdb/table.h>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <vector>
#include <fcntl.h>
#include <unistd.h>

namespace
{
using Clock = std::chrono::steady_clock;

void Require(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

void Check(const rocksdb::Status &status)
{
    Require(status.ok(), status.ToString());
}

struct File
{
    int fd;
    File(const std::string &path, int flags) : fd(open(path.c_str(), flags, 0600))
    {
        Require(fd >= 0, "open: " + path + ": " + std::strerror(errno));
    }
    ~File() { close(fd); }
};

uint64_t Word(uint64_t position)
{
    auto value = position + 0x9e3779b97f4a7c15ULL;
    value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
    value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
    return value ^ (value >> 31);
}

uint64_t ProcessReads()
{
    std::ifstream input("/proc/self/io");
    std::string key;
    uint64_t value;
    while (input >> key >> value)
        if (key == "read_bytes:")
            return value;
    throw std::runtime_error("Cannot read /proc/self/io");
}

struct Row
{
    uint64_t key;
    double us;
    uint64_t blockHits = 0, blockReads = 0, blockBytes = 0;
    uint64_t blobHits = 0, blobReads = 0, blobBytes = 0, fsBytes = 0;
    double fsReadUs = 0;
};

void Save(const std::string &path, const std::vector<Row> &rows, uint64_t reads)
{
    std::ofstream out(path);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << std::setprecision(10)
        << "request,key_or_offset,us,block_hits,block_reads,block_bytes,blob_hits,blob_reads,blob_bytes,"
           "fs_bytes,fs_read_us\n";
    for (size_t i = 0; i < rows.size(); ++i)
    {
        const auto &r = rows[i];
        out << i << "," << r.key << "," << r.us << "," << r.blockHits << "," << r.blockReads << ","
            << r.blockBytes << "," << r.blobHits << "," << r.blobReads << "," << r.blobBytes << ","
            << r.fsBytes << "," << r.fsReadUs << "\n";
    }
    std::ofstream meta(path + ".meta.csv");
    meta.exceptions(std::ios::badbit | std::ios::failbit);
    meta << "requests,process_read_bytes\n" << rows.size() << "," << reads << "\n";
}

void NewOutput(const std::string &path)
{
    Require(!std::filesystem::exists(path) && !std::filesystem::exists(path + ".meta.csv"),
            "Refusing to overwrite output");
}

void PrepareFile(const std::string &path, uint64_t bytes)
{
    Require(bytes >= 4096 && bytes <= (1ULL << 30) && bytes % 4096 == 0, "Invalid file size");
    File file(path, O_WRONLY | O_CREAT | O_EXCL);
    std::vector<uint64_t> buffer(1 << 17);
    for (uint64_t offset = 0; offset < bytes;)
    {
        auto length = std::min<uint64_t>(buffer.size() * sizeof(uint64_t), bytes - offset);
        for (size_t i = 0; i < length / sizeof(uint64_t); ++i)
            buffer[i] = Word(offset / sizeof(uint64_t) + i);
        Require(write(file.fd, buffer.data(), length) == ssize_t(length), "Incomplete preparation write");
        offset += length;
    }
    Require(fdatasync(file.fd) == 0, "fdatasync failed");
    Require(posix_fadvise(file.fd, 0, 0, POSIX_FADV_DONTNEED) == 0, "File-local fadvise failed");
}

void ReadFile(const std::string &path, const std::string &out, uint64_t block, int count, unsigned seed,
              const std::string &mode)
{
    NewOutput(out);
    Require((mode == "direct" || mode == "buffered") && block >= 4096 && block <= (1 << 20) &&
                block % 4096 == 0 && count > 0 && count <= 1000000,
            "Invalid file measurement settings");
    const auto bytes = std::filesystem::file_size(path);
    Require(bytes >= block, "File too small");
    File file(path, O_RDONLY | (mode == "direct" ? O_DIRECT : 0));
    void *allocation = nullptr;
    Require(posix_memalign(&allocation, 4096, block) == 0, "Cannot allocate aligned read buffer");
    std::unique_ptr<void, decltype(&free)> buffer(allocation, free);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<uint64_t> offsets(0, bytes / block - 1);
    std::vector<Row> rows(count);
    for (auto &row : rows)
        row.key = offsets(rng) * block;
    const auto read = [&](uint64_t offset) {
        ssize_t length;
        do
        {
            length = pread(file.fd, buffer.get(), block, offset);
        } while (length < 0 && errno == EINTR);
        if (length != ssize_t(block))
            throw std::runtime_error("Incomplete pread: " + std::string(std::strerror(errno)));
    };
    if (mode == "buffered")
        for (const auto &row : rows)
            read(row.key);
    const auto before = ProcessReads();
    for (auto &row : rows)
    {
        const auto start = Clock::now();
        read(row.key);
        row.us = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
        const auto *words = static_cast<uint64_t *>(buffer.get());
        Require(words[0] == Word(row.key / 8) &&
                    words[block / 8 - 1] == Word((row.key + block - 8) / 8),
                "File data verification failed");
        row.fsBytes = block;
    }
    Save(out, rows, ProcessReads() - before);
}

rocksdb::Options Options(bool blob, bool direct, const std::shared_ptr<rocksdb::Cache> &cache)
{
    rocksdb::Options options;
    options.IncreaseParallelism();
    options.OptimizeLevelStyleCompaction();
    options.target_file_size_base = 128UL * 1024 * 1024;
    options.target_file_size_multiplier = 2;
    options.max_bytes_for_level_base = 16UL * 1024 * 1024 * 1024;
    options.max_bytes_for_level_multiplier = 4;
    options.max_subcompactions = 16;
    options.num_levels = 4;
    options.level0_file_num_compaction_trigger = 1;
    options.level_compaction_dynamic_level_bytes = false;
    options.write_buffer_size = 16UL * 1024 * 1024;
    options.enable_blob_files = blob;
    options.min_blob_size = 64;
    options.blob_file_size = 8UL << 30;
    options.blob_compression_type = rocksdb::kNoCompression;
    options.enable_blob_garbage_collection = true;
    options.compaction_pri = rocksdb::kRoundRobin;
    options.blob_garbage_collection_age_cutoff = 0.4;
    options.use_direct_reads = direct;
    options.disable_auto_compactions = true;
    if (!blob)
        options.compression = rocksdb::kNoCompression;
    rocksdb::BlockBasedTableOptions table;
    table.block_cache = cache;
    table.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, true));
    table.optimize_filters_for_memory = true;
    options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table));
    return options;
}

std::string Key(int number)
{
    const auto text = std::to_string(number);
    return std::string(12 - text.size(), '0') + text;
}

std::string Value(int number, int bytes)
{
    std::string value(bytes, '\0');
    for (int offset = 0; offset < bytes; offset += 8)
    {
        const auto word = Word(uint64_t(number) * bytes / 8 + offset / 8);
        memcpy(value.data() + offset, &word, std::min(8, bytes - offset));
    }
    return value;
}

void PrepareDB(const std::string &path, int bytes, int keys, bool blob)
{
    Require(!std::filesystem::exists(path), "Refusing to overwrite DB");
    auto options = Options(blob, false, std::shared_ptr<rocksdb::Cache>(rocksdb::NewLRUCache(128ULL << 20)));
    options.create_if_missing = true;
    rocksdb::DB *raw = nullptr;
    Check(rocksdb::DB::Open(options, path, &raw));
    std::unique_ptr<rocksdb::DB> db(raw);
    rocksdb::WriteOptions write;
    write.disableWAL = true;
    for (int key = 0; key < keys; ++key)
        Check(db->Put(write, Key(key), Value(key, bytes)));
    rocksdb::FlushOptions flush;
    flush.wait = true;
    Check(db->Flush(flush));
}

void ReadDB(const std::string &path, const std::string &out, int bytes, int keys, int count, unsigned seed,
            bool blob, const std::string &mode)
{
    NewOutput(out);
    Require(mode == "hit" || mode == "miss-page" || mode == "miss-direct", "Invalid RocksDB mode");
    Require(count > 0 && count <= 1000000, "Invalid request count");
    auto cache = std::shared_ptr<rocksdb::Cache>(rocksdb::NewLRUCache(256ULL << 20));
    auto options = Options(blob, mode == "miss-direct", cache);
    rocksdb::DB *raw = nullptr;
    Check(rocksdb::DB::Open(options, path, &raw));
    std::unique_ptr<rocksdb::DB> db(raw);
    rocksdb::ReadOptions read;
    read.fill_cache = mode == "hit";
    std::string value;
    for (int key = 0; key < keys; ++key)
    {
        Check(db->Get(read, Key(key), &value));
        Require(value == Value(key, bytes), "DB warmup verification failed");
    }
    std::mt19937 rng(seed);
    std::uniform_int_distribution<int> select(0, keys - 1);
    std::vector<Row> rows(count);
    std::vector<std::string> keyNames, values;
    for (int key = 0; key < keys; ++key)
    {
        keyNames.push_back(Key(key));
        values.push_back(Value(key, bytes));
    }
    for (auto &row : rows)
        row.key = select(rng);
    auto *perf = rocksdb::get_perf_context();
    auto *io = rocksdb::get_iostats_context();
    rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTime);
    const auto before = ProcessReads();
    for (auto &row : rows)
    {
        perf->Reset();
        io->Reset();
        const auto start = Clock::now();
        const auto status = db->Get(read, keyNames[row.key], &value);
        row.us = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
        Check(status);
        row.blockHits = perf->block_cache_hit_count;
        row.blockReads = perf->block_read_count;
        row.blockBytes = perf->block_read_byte;
        row.blobHits = perf->blob_cache_hit_count;
        row.blobReads = perf->blob_read_count;
        row.blobBytes = perf->blob_read_byte;
        row.fsBytes = io->bytes_read;
        row.fsReadUs = io->read_nanos / 1000.0;
        Require(value == values[row.key], "DB result verification failed");
    }
    Save(out, rows, ProcessReads() - before);
}
} // namespace

int main(int argc, char **argv)
{
    try
    {
        Require(argc >= 2, "Expected prepare-file, file, prepare-db or rocks");
        const std::string command = argv[1];
        if (command == "prepare-file" && argc == 4)
            PrepareFile(argv[2], std::stoull(argv[3]));
        else if (command == "file" && argc == 8)
            ReadFile(argv[2], argv[3], std::stoull(argv[4]), std::stoi(argv[5]), std::stoul(argv[6]), argv[7]);
        else if ((command == "prepare-db" && argc == 6) || (command == "rocks" && argc == 10))
        {
            const int bytes = std::stoi(argv[command == "rocks" ? 4 : 3]);
            const int keys = std::stoi(argv[command == "rocks" ? 5 : 4]);
            const std::string layout = argv[command == "rocks" ? 8 : 5];
            Require(bytes >= 64 && bytes <= (1 << 20) && keys > 0 && keys <= 16384 &&
                        uint64_t(bytes) * keys <= (128ULL << 20) && (layout == "blob" || layout == "inline"),
                    "Invalid DB settings");
            if (command == "prepare-db")
                PrepareDB(argv[2], bytes, keys, layout == "blob");
            else
                ReadDB(argv[2], argv[3], bytes, keys, std::stoi(argv[6]), std::stoul(argv[7]),
                       layout == "blob", argv[9]);
        }
        else
            throw std::runtime_error("Invalid arguments");
    }
    catch (const std::exception &error)
    {
        std::cerr << "IO benchmark failed: " << error.what() << "\n";
        return 1;
    }
}
