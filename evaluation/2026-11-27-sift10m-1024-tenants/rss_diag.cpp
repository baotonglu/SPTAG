#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/TenantIndexManager.h"
#include "inc/Core/VectorIndex.h"

#include <chrono>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <malloc.h>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace SPTAG;

namespace
{
struct ProcMem
{
    double rssMiB = 0;
    double anonMiB = 0;
    double fileMiB = 0;
    int threads = 0;
    double vmSizeMiB = 0;
};

ProcMem ReadMem()
{
    ProcMem m;
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line))
    {
        auto parseKb = [&](const char *prefix, double &out) {
            size_t len = std::strlen(prefix);
            if (line.rfind(prefix, 0) == 0)
            {
                std::istringstream iss(line.substr(len));
                double kb = 0;
                iss >> kb;
                out = kb / 1024.0;
            }
        };
        parseKb("VmRSS:", m.rssMiB);
        parseKb("RssAnon:", m.anonMiB);
        parseKb("RssFile:", m.fileMiB);
        parseKb("VmSize:", m.vmSizeMiB);
        if (line.rfind("Threads:", 0) == 0)
        {
            std::istringstream iss(line.substr(8));
            iss >> m.threads;
        }
    }
    return m;
}

void PrintStage(const std::string &stage)
{
    auto m = ReadMem();
    struct mallinfo2 mi = mallinfo2();
    std::cout << std::left << std::setw(38) << stage
              << " RSS=" << std::fixed << std::setprecision(2) << std::setw(8) << m.rssMiB << " MiB"
              << " (Anon=" << std::setw(8) << m.anonMiB << ", File=" << std::setw(7) << m.fileMiB << ")"
              << " VmSize=" << std::setw(9) << m.vmSizeMiB << " MiB"
              << " Threads=" << std::setw(5) << m.threads
              << " mallinfo(uord=" << std::setw(8) << (mi.uordblks / (1024.0 * 1024.0))
              << ", ford=" << std::setw(7) << (mi.fordblks / (1024.0 * 1024.0))
              << ", hblkhd=" << std::setw(7) << (mi.hblkhd / (1024.0 * 1024.0)) << " MiB)"
              << std::endl;
}

std::string TenantName(int idx)
{
    std::ostringstream oss;
    oss << "t" << std::setw(4) << std::setfill('0') << idx;
    return oss.str();
}
} // namespace

int main(int argc, char **argv)
{
    std::string root = "/datadisk/sptag-backends-bdc176fc/sift10m-1024-20261127/skewed-1024-rocksdb";
    if (argc > 1)
        root = argv[1];

    std::cout << "sizeof(FineGrainedLock::mutex[32768]) = " << (32768ULL * sizeof(std::mutex)) / 1024.0 << " KiB\n";
    std::cout << "sizeof(ExtraDynamicSearcher<uint8_t>) = " << sizeof(SPANN::ExtraDynamicSearcher<uint8_t>) << " B\n";
    std::cout << "sizeof(SPANN::ExtraWorkSpace) = " << sizeof(SPANN::ExtraWorkSpace) << " B\n";
    std::cout << "sizeof(COMMON::WorkSpace) = " << sizeof(COMMON::WorkSpace) << " B\n";

    PrintStage("0. Start");

    ByteArray query = ByteArray::Alloc(128);
    std::memset(query.Data(), 1, 128);

    // Phase A: Open with maxResident=256, cache=512 MiB
    SPANN::TenantIndexManager::Limits limits;
    limits.maxTenants = 2048;
    limits.maxVectorsPerTenant = 1000000;
    limits.maxResidentTenants = 256;
    limits.cacheBytes = 512ULL << 20;
    limits.posting.storage = Storage::ROCKSDBIO;

    std::unique_ptr<SPANN::TenantIndexManager> mgr;
    auto st = SPANN::TenantIndexManager::Open(root, limits, mgr);
    if (st != ErrorCode::Success)
    {
        std::cerr << "Open failed: " << int(st) << std::endl;
        return 1;
    }
    PrintStage("1. After Open (1024 tenants)");
    malloc_trim(0);
    PrintStage("1b. After Open + malloc_trim");

    // Load 1, 10, 64, 128, 256 small tenants (indices 64..319) on single thread first
    std::vector<BasicResult> res;
    for (int i = 64; i < 320; ++i)
    {
        mgr->Search(TenantName(i), query, 5, res, VectorValueType::UInt8, 128);
        int loaded = i - 64 + 1;
        if (loaded == 1 || loaded == 10 || loaded == 64 || loaded == 128 || loaded == 256)
            PrintStage("2. Single-thread loaded " + std::to_string(loaded) + " small");
    }

    // Now have 16 worker threads each query all 256 resident small tenants (>64 slot cap per thread!)
    {
        std::vector<std::thread> workers;
        for (int t = 0; t < 16; ++t)
        {
            workers.emplace_back([&] {
                std::vector<BasicResult> r;
                for (int round = 0; round < 3; ++round)
                {
                    for (int i = 64; i < 320; ++i)
                        mgr->Search(TenantName(i), query, 5, r, VectorValueType::UInt8, 128);
                }
            });
        }
        for (auto &w : workers)
            w.join();
    }
    PrintStage("3. After 16T x 3 rounds on 256 res");

    // Now trigger LRU churn across all 960 small tenants (indices 64..1023) with maxResident=256 across 16 threads
    for (int pass = 1; pass <= 3; ++pass)
    {
        std::atomic<int> nextQ{0};
        std::vector<std::thread> workers;
        for (int t = 0; t < 16; ++t)
        {
            workers.emplace_back([&] {
                std::vector<BasicResult> r;
                for (int q = nextQ++; q < 2000; q = nextQ++)
                {
                    int idx = 64 + (q % 960);
                    mgr->Search(TenantName(idx), query, 5, r, VectorValueType::UInt8, 128);
                }
            });
        }
        for (auto &w : workers)
            w.join();
        PrintStage("4. After LRU churn pass " + std::to_string(pass));
    }

    malloc_trim(0);
    PrintStage("5. After LRU churn + malloc_trim");

    mgr->Close();
    mgr.reset();
    PrintStage("6. After Close()");
    malloc_trim(0);
    PrintStage("6b. After Close() + malloc_trim");
    return 0;
}
