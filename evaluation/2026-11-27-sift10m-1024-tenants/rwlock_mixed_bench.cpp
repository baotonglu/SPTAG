// Benchmark 4096-bucket cache-line-aligned FineGrainedRWLock vs 256-bucket unaligned
// and validate end-to-end high-concurrency multi-tenant mixed Search + Insert/Split.
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/Common/FineGrainedLock.h"
#include "inc/Core/SPANN/TenantIndexManager.h"
#include "inc/Core/VectorIndex.h"
#include "inc/Helper/SimpleIniReader.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace SPTAG;
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

namespace
{
// Exact 256-bucket unaligned implementation prior to the 4096-bucket change, for A/B comparison
class Unaligned256RWLock
{
  public:
    std::shared_timed_mutex &operator[](SizeType idx)
    {
        Bucket &bucket = EnsureBuckets()[BucketIndex(idx)];
        std::lock_guard<std::mutex> guard(bucket.mutex);
        auto iter = bucket.locks.find(idx);
        if (iter == bucket.locks.end())
            iter = bucket.locks.emplace(idx, std::make_unique<std::shared_timed_mutex>()).first;
        return *iter->second;
    }

  private:
    struct Bucket
    {
        std::mutex mutex;
        std::unordered_map<SizeType, std::unique_ptr<std::shared_timed_mutex>> locks;
    };

    Bucket *EnsureBuckets() const
    {
        auto *b = m_ptr.load(std::memory_order_acquire);
        if (!b)
        {
            std::call_once(m_once, [this, &b] {
                m_buckets.reset(new Bucket[BucketSize + 1]);
                b = m_buckets.get();
                m_ptr.store(b, std::memory_order_release);
            });
            b = m_ptr.load(std::memory_order_acquire);
        }
        return b;
    }

    static inline std::uint64_t BucketIndex(SizeType idx)
    {
        std::uint64_t key = static_cast<std::uint64_t>(idx);
        return (key * 99991 + _rotl64(key, 2) + 101) & BucketSize;
    }

    static constexpr std::uint64_t BucketSize = 255;
    mutable std::once_flag m_once;
    mutable std::unique_ptr<Bucket[]> m_buckets;
    mutable std::atomic<Bucket *> m_ptr{nullptr};
};

double ReadRssMiB()
{
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line))
    {
        if (line.rfind("VmRSS:", 0) == 0)
        {
            std::istringstream iss(line.substr(6));
            double kb = 0;
            iss >> kb;
            return kb / 1024.0;
        }
    }
    return -1.0;
}

template <typename LockTable>
double BenchLockTable(const std::string &label, int numThreads, int opsPerThread, int keySpace)
{
    LockTable table;
    // Pre-populate keySpace posting locks (steady-state active tenant)
    for (int k = 0; k < keySpace; ++k)
        (void)table[k];

    std::atomic<bool> start{false};
    std::atomic<int> ready{0};
    std::vector<std::thread> workers;
    workers.reserve(numThreads);

    for (int t = 0; t < numThreads; ++t)
    {
        workers.emplace_back([&, t] {
            std::mt19937 rng(1337 + t * 97);
            std::uniform_int_distribution<int> dist(0, keySpace - 1);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
            {
            }
            volatile uint64_t sink = 0;
            for (int i = 0; i < opsPerThread; ++i)
            {
                SizeType hid = dist(rng);
                std::unique_lock<std::shared_timed_mutex> lk(table[hid]);
                sink += static_cast<uint64_t>(hid);
            }
            (void)sink;
        });
    }

    while (ready.load(std::memory_order_acquire) < numThreads)
        std::this_thread::yield();

    auto t0 = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto &w : workers)
        w.join();
    double sec = std::chrono::duration<double>(Clock::now() - t0).count();
    double mops = (double(numThreads) * opsPerThread) / sec / 1e6;
    std::cout << std::left << std::setw(34) << label
              << " threads=" << std::setw(3) << numThreads
              << " throughput=" << std::fixed << std::setprecision(2) << std::setw(7) << mops << " Mops/s"
              << std::endl;
    return mops;
}

void RunMixedTenantWorkload(const std::string &iniPath, const std::string &workRoot)
{
    fs::remove_all(workRoot);
    fs::create_directories(workRoot);

    constexpr int kTenants = 16;
    constexpr int kInitVecs = 2000;
    constexpr int kDim = 128;

    SPANN::TenantIndexManager::Limits limits;
    limits.maxTenants = 128;
    limits.maxVectorsPerTenant = 100000;
    limits.maxResidentTenants = 64;
    limits.maxResidentBytes = 8ULL << 30;
    limits.cacheBytes = 512ULL << 20;
    limits.posting.storage = Storage::ROCKSDBIO;

    std::unique_ptr<SPANN::TenantIndexManager> mgr;
    if (SPANN::TenantIndexManager::Open(workRoot, limits, mgr) != ErrorCode::Success)
        throw std::runtime_error("Failed to open TenantIndexManager");

    Helper::IniReader ini;
    if (ini.LoadIniFile(iniPath) != ErrorCode::Success)
        throw std::runtime_error("Failed to load INI file: " + iniPath);

    std::mt19937 gen(42);
    std::uniform_int_distribution<int> byteDist(0, 255);
    std::vector<uint8_t> initBuf(kInitVecs * kDim);
    for (auto &b : initBuf)
        b = static_cast<uint8_t>(byteDist(gen));

    ByteArray initBytes(initBuf.data(), initBuf.size(), false);

    for (int i = 0; i < kTenants; ++i)
    {
        std::string tid = "mt_" + std::to_string(i);
        if (mgr->Create(tid, VectorValueType::UInt8, kDim, DistCalcMethod::L2, initBytes, kInitVecs,
                        IndexAlgoType::BKT, 2, &ini) != ErrorCode::Success)
            throw std::runtime_error("Create failed for " + tid);
    }

    double rssAfterBuild = ReadRssMiB();

    for (int numThreads : {16, 32})
    {
        constexpr int kOpsPerThread = 400;
        std::atomic<int> searchOk{0}, insertOk{0}, errCount{0};
        std::vector<double> searchLats(numThreads * kOpsPerThread, -1.0);
        std::vector<double> insertLats(numThreads * kOpsPerThread, -1.0);

        auto t0 = Clock::now();
        std::vector<std::thread> workers;
        for (int t = 0; t < numThreads; ++t)
        {
            workers.emplace_back([&, t] {
                std::mt19937 rng(2026 + t * 131);
                std::uniform_int_distribution<int> tDist(0, kTenants - 1);
                std::uniform_int_distribution<int> opDist(0, 9);
                std::uniform_int_distribution<int> vDist(0, 255);

                ByteArray vec = ByteArray::Alloc(kDim);
                std::vector<BasicResult> res;

                for (int i = 0; i < kOpsPerThread; ++i)
                {
                    for (int d = 0; d < kDim; ++d)
                        vec.Data()[d] = static_cast<uint8_t>(vDist(rng));
                    std::string tid = "mt_" + std::to_string(tDist(rng));
                    size_t slot = size_t(t) * kOpsPerThread + i;

                    auto s0 = Clock::now();
                    if (opDist(rng) < 8)
                    {
                        auto rc = mgr->Search(tid, vec, 5, res, VectorValueType::UInt8, kDim);
                        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s0).count();
                        if (rc == ErrorCode::Success)
                        {
                            searchLats[slot] = ms;
                            searchOk.fetch_add(1, std::memory_order_relaxed);
                        }
                        else
                        {
                            errCount.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                    else
                    {
                        SizeType firstID = -1;
                        auto rc = mgr->Insert(tid, vec, 1, firstID, VectorValueType::UInt8, kDim);
                        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s0).count();
                        if (rc == ErrorCode::Success)
                        {
                            insertLats[slot] = ms;
                            insertOk.fetch_add(1, std::memory_order_relaxed);
                        }
                        else
                        {
                            errCount.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                }
            });
        }
        for (auto &w : workers)
            w.join();
        double elapsed = std::chrono::duration<double>(Clock::now() - t0).count();

        auto p99Of = [](std::vector<double> &v) {
            std::vector<double> clean;
            for (double x : v)
                if (x >= 0.0)
                    clean.push_back(x);
            if (clean.empty())
                return 0.0;
            std::sort(clean.begin(), clean.end());
            return clean[std::min(clean.size() - 1, size_t(clean.size() * 0.99))];
        };

        std::cout << "[Mixed 80/20 R/W] threads=" << numThreads
                  << " searchQPS=" << std::fixed << std::setprecision(1) << (searchOk.load() / elapsed)
                  << " (p99=" << std::setprecision(2) << p99Of(searchLats) << " ms)"
                  << " insertRate=" << std::setprecision(1) << (insertOk.load() / elapsed) << " vec/s"
                  << " (p99=" << std::setprecision(2) << p99Of(insertLats) << " ms)"
                  << " errors=" << errCount.load()
                  << " rssAfterBuild=" << rssAfterBuild << " MiB"
                  << " rssAfterMixed=" << ReadRssMiB() << " MiB"
                  << std::endl;
    }

    mgr.reset();
    fs::remove_all(workRoot);
}
} // namespace

int main(int argc, char **argv)
{
    std::string iniPath = "/home/baotonglu/SPTAG/evaluation/2026-11-27-sift10m-1024-tenants/profile-build16.ini";
    std::string workRoot = "/datadisk/sptag-backends-bdc176fc/tmp-rwlock-mixed-bench";
    if (argc > 1)
        iniPath = argv[1];
    if (argc > 2)
        workRoot = argv[2];

    std::cout << "=== Part 1: FineGrainedRWLock Contention Microbenchmark (4000 active posting locks) ===\n";
    for (int thr : {16, 32, 64})
    {
        double m256 = BenchLockTable<Unaligned256RWLock>("256-bucket (unaligned)", thr, 200000, 4000);
        double m4096 = BenchLockTable<COMMON::FineGrainedRWLock>("4096-bucket (alignas(64))", thr, 200000, 4000);
        std::cout << "  -> Speedup at " << thr << " threads: " << std::fixed << std::setprecision(2)
                  << (m4096 / m256) << "x\n";
    }

    std::cout << "\n=== Part 2: End-to-End Multi-Tenant Mixed 80/20 Search+Insert Stress ===\n";
    RunMixedTenantWorkload(iniPath, workRoot);
    return 0;
}
