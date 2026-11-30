#include "inc/Core/SPANN/ExtraRocksDBController.h"
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/ExtraTiKVController.h"
#include "inc/Core/VectorSet.h"
#include <atomic>
#include <chrono>
#include <cmath>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sys/resource.h>
#include <thread>

using namespace SPTAG;
using Clock = std::chrono::high_resolution_clock;

void Check(ErrorCode status)
{
    if (status != ErrorCode::Success)
        throw std::runtime_error("Native API failure: " + std::to_string(int(status)));
}

#include "converter.h"
#include "version-import.h"

uint64_t IO(const std::string& field)
{
    std::ifstream in("/proc/self/io");
    std::string key;
    uint64_t value;
    while (in >> key >> value)
        if (key == field + ":") return value;
    throw std::runtime_error("Missing /proc/self/io field");
}

void Run(const std::string& root, const std::string& query, const std::string& output, int expected)
{
    if (std::filesystem::exists(output)) throw std::runtime_error("Output already exists");
    std::ifstream in(query, std::ios::binary);
    in.exceptions(std::ios::badbit | std::ios::failbit);
    int32_t count, dim;
    in.read(reinterpret_cast<char*>(&count), 4);
    in.read(reinterpret_cast<char*>(&dim), 4);
    if (count != expected || dim != 128) throw std::runtime_error("Wrong query shape");
    std::vector<uint8_t> vectors(size_t(count) * dim);
    in.read(reinterpret_cast<char*>(vectors.data()), vectors.size());
    std::shared_ptr<VectorIndex> index;
    Check(VectorIndex::LoadIndex(root, index));
    auto* spann = dynamic_cast<SPANN::Index<uint8_t>*>(index.get());
    if (!spann) throw std::runtime_error("Expected native UInt8 SPANN");
    std::filesystem::create_directory(output);
    std::ofstream(output + "/restore-ready") << "ready\n";
    if (expected == 10000)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(20);
        while (!std::filesystem::exists(output + "/measurement-go"))
        {
            if (std::chrono::steady_clock::now() > deadline) throw std::runtime_error("Stability gate timeout");
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }
    std::ofstream batches(output + "/batches.csv"), queries(output + "/queries.csv"), answers(output + "/answers.csv");
    for (auto* f : {&batches, &queries, &answers})
    {
        f->exceptions(std::ios::badbit | std::ios::failbit);
        *f << std::setprecision(17);
    }
    batches << "pass,phase,queries,threads,elapsed_us,elapsed_s_float,qps_float,mean_ms,p50_ms,p95_ms,p99_ms,process_read_bytes,process_write_bytes,cpu_seconds,maxrss_kib\n";
    queries << "pass,query,status,ms,attempted,latency_recorded\n";
    answers << "pass,query,rank,id,distance_bits,buffer_slot_present\n";
    for (int pass = 0; pass < 4; ++pass)
    {
        std::vector<QueryResult> results(count);
        for (int q = 0; q < count; ++q) results[q] = QueryResult(vectors.data() + size_t(q) * dim, 5, false);
        std::vector<float> latency(count);
        std::vector<int> statuses(count, -1);
        std::atomic_size_t next(0);
        std::exception_ptr failure;
        std::mutex failureMutex;
        std::vector<std::thread> threads;
        threads.reserve(16);
        rusage before{}, after{};
        const auto reads = IO("read_bytes"), writes = IO("write_bytes");
        getrusage(RUSAGE_SELF, &before);
        std::ofstream(output + "/pass-" + std::to_string(pass) + "-start") << "start\n";
        const auto start = Clock::now();
        for (int t = 0; t < 16; ++t)
            threads.emplace_back([&] {
                try
                {
                    size_t q;
                    while ((q = next.fetch_add(1)) < size_t(count))
                    {
                        const auto a = Clock::now();
                        const auto status = spann->SearchIndex(results[q], nullptr);
                        const auto b = Clock::now();
                        statuses[q] = int(status);
                        Check(status);
                        latency[q] = std::chrono::duration_cast<std::chrono::microseconds>(b-a).count() / 1000.0f;
                    }
                }
                catch (...)
                {
                    std::lock_guard<std::mutex> guard(failureMutex);
                    if (!failure) failure = std::current_exception();
                }
            });
        for (auto& thread : threads) thread.join();
        const auto end = Clock::now();
        getrusage(RUSAGE_SELF, &after);
        const auto readBytes = IO("read_bytes") - reads, writeBytes = IO("write_bytes") - writes;
        std::ofstream(output + "/pass-" + std::to_string(pass) + "-done") << "done\n";
        const auto assigned = std::min(next.load(), size_t(count));
        for (int q = 0; q < count; ++q)
        {
            queries << pass << "," << q << "," << statuses[q] << "," << latency[q]
                    << "," << (size_t(q) < assigned) << "," << (size_t(q) < assigned && statuses[q] == 0) << "\n";
            for (int rank = 0; rank < 5; ++rank)
            {
                const auto* result = results[q].GetResult(rank);
                answers << pass << "," << q << "," << rank << ",";
                if (result)
                {
                    uint32_t bits;
                    memcpy(&bits, &result->Dist, 4);
                    answers << result->VID << "," << bits << ",1\n";
                }
                else
                    answers << ",,0\n";
            }
        }
        queries.flush();
        answers.flush();
        if (failure) std::rethrow_exception(failure);
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(end-start).count();
        const float seconds = us / 1000000.0f;
        float mean = 0;
        for (int q = 0; q < count; ++q)
        {
            if (statuses[q] != 0 || !std::isfinite(latency[q]) || latency[q] < 0)
                throw std::runtime_error("Invalid query status or latency");
            mean += latency[q];
            for (int rank = 0; rank < 5; ++rank)
            {
                const auto* result = results[q].GetResult(rank);
                if (!result || result->VID < 0 || !std::isfinite(result->Dist))
                    throw std::runtime_error("Invalid result");
            }
        }
        auto ordered = latency;
        std::sort(ordered.begin(), ordered.end());
        const auto cpu = [](const rusage& r) {
            return r.ru_utime.tv_sec + r.ru_utime.tv_usec * 1e-6 +
                   r.ru_stime.tv_sec + r.ru_stime.tv_usec * 1e-6;
        };
        batches << pass << "," << (pass % 2 ? "measured" : "warmup") << "," << count << ",16,"
                << us << "," << seconds << "," << count / seconds << "," << mean / count << ","
                << ordered[count/2] << "," << ordered[count*95/100] << "," << ordered[count*99/100] << ","
                << readBytes << "," << writeBytes << "," << cpu(after)-cpu(before) << "," << after.ru_maxrss << "\n";
        batches.flush(); queries.flush(); answers.flush();
        std::cout << "pass=" << pass << " qps=" << count/seconds << std::endl;
    }
}

int main(int argc, char** argv)
{
    try
    {
        if (argc == 5 && std::string(argv[1]) == "convert-fileio") Convert(argv[2], argv[3], argv[4]);
        else if (argc == 6 && std::string(argv[1]) == "import-tikv") ImportTiKV(argv[2], argv[3], argv[4], argv[5]);
        else if (argc == 6 && std::string(argv[1]) == "verify-tikv") ImportTiKV(argv[2], argv[3], argv[4], argv[5], false);
        else if (argc == 6 && std::string(argv[1]) == "import-versions") VersionsTiKV(argv[2], argv[3], argv[4], argv[5], true);
        else if (argc == 6 && std::string(argv[1]) == "verify-versions") VersionsTiKV(argv[2], argv[3], argv[4], argv[5], false);
        else if (argc == 5 && std::string(argv[1]) == "verify-rocksdb") VerifyRocks(argv[2], argv[3], argv[4]);
        else if (argc == 6 && std::string(argv[1]) == "run") Run(argv[2], argv[3], argv[4], std::stoi(argv[5]));
        else throw std::runtime_error("convert-fileio SOURCE DEST MANIFEST | import-tikv SOURCE PD PREFIX MANIFEST | verify-rocksdb SOURCE UNUSED MANIFEST | run INDEX QUERIES OUTPUT COUNT");
        return 0;
    }
    catch (const std::exception& e) { std::cerr << "FATAL: " << e.what() << std::endl; return 1; }
}
