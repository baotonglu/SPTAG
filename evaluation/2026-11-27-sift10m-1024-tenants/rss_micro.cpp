#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/TenantIndexManager.h"
#include "inc/Core/VectorIndex.h"

#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <malloc.h>
#include <sstream>
#include <string>

using namespace SPTAG;

namespace
{
struct MemSnap
{
    double rssKb = 0;
    double anonKb = 0;
    size_t uord = 0;
    size_t hblkhd = 0;
    int threads = 0;
};

MemSnap Snap()
{
    MemSnap m;
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line))
    {
        if (line.rfind("VmRSS:", 0) == 0)
        {
            std::istringstream iss(line.substr(6));
            iss >> m.rssKb;
        }
        else if (line.rfind("RssAnon:", 0) == 0)
        {
            std::istringstream iss(line.substr(8));
            iss >> m.anonKb;
        }
        else if (line.rfind("Threads:", 0) == 0)
        {
            std::istringstream iss(line.substr(8));
            iss >> m.threads;
        }
    }
    auto mi = mallinfo2();
    m.uord = mi.uordblks;
    m.hblkhd = mi.hblkhd;
    return m;
}

void ReportDelta(const std::string &name, const MemSnap &a, const MemSnap &b, int count = 1)
{
    double dRss = (b.rssKb - a.rssKb) / 1024.0 / count;
    double dAnon = (b.anonKb - a.anonKb) / 1024.0 / count;
    double dHeap = (double(b.uord + b.hblkhd) - double(a.uord + a.hblkhd)) / (1024.0 * 1024.0) / count;
    double dThr = double(b.threads - a.threads) / count;
    std::cout << std::left << std::setw(42) << name
              << " dHeap=" << std::fixed << std::setprecision(3) << std::setw(8) << dHeap << " MiB"
              << " dRSS=" << std::setw(8) << dRss << " MiB"
              << " dAnon=" << std::setw(8) << dAnon << " MiB"
              << " dThreads=" << std::setprecision(1) << dThr << std::endl;
}
} // namespace

int main()
{
    const int N = 50;
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<COMMON::FineGrainedLock>> v;
        for (int i = 0; i < N; ++i)
            v.push_back(std::make_unique<COMMON::FineGrainedLock>());
        auto s1 = Snap();
        ReportDelta("FineGrainedLock (mutex[32768])", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<COMMON::FineGrainedRWLock>> v;
        for (int i = 0; i < N; ++i)
            v.push_back(std::make_unique<COMMON::FineGrainedRWLock>());
        auto s1 = Snap();
        ReportDelta("FineGrainedRWLock (cold/uninitialized)", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<COMMON::FineGrainedRWLock>> v;
        for (int i = 0; i < N; ++i)
        {
            auto p = std::make_unique<COMMON::FineGrainedRWLock>();
            // Touch 100 posting locks
            for (int k = 0; k < 100; ++k)
                (void)(*p)[k];
            v.push_back(std::move(p));
        }
        auto s1 = Snap();
        ReportDelta("FineGrainedRWLock (100 locks touched)", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<SPANN::ExtraWorkSpace>> v;
        for (int i = 0; i < N * 8; ++i)
        {
            auto ws = std::make_unique<SPANN::ExtraWorkSpace>();
            ws->Initialize(4096, 2, 64, 8 * 4096, true, false);
            v.push_back(std::move(ws));
        }
        auto s1 = Snap();
        ReportDelta("8x ExtraWorkSpace (unpooled, per tenant)", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<SPANN::ExtraWorkSpace>> v;
        for (int i = 0; i < N * 8; ++i)
        {
            auto ws = std::make_unique<SPANN::ExtraWorkSpace>();
            ws->UseWorkerScratch(4096, 2);
            ws->EnableWorkerBuffers();
            ws->Initialize(4096, 2, 64, 8 * 4096, true, false);
            v.push_back(std::move(ws));
        }
        auto s1 = Snap();
        ReportDelta("8x ExtraWorkSpace (pooled on main thread)", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::thread> threads;
        std::mutex mtx;
        std::condition_variable cv;
        bool stop = false;
        std::atomic<int> ready{0};
        for (int i = 0; i < N * 8; ++i)
        {
            threads.emplace_back([&] {
                SPANN::ExtraWorkSpace ws;
                ws.UseWorkerScratch(4096, 4);
                ws.EnableWorkerBuffers();
                ws.Initialize(4096, 4, 64, 8 * 4096, true, false);
                ready.fetch_add(1);
                std::unique_lock<std::mutex> lk(mtx);
                cv.wait(lk, [&] { return stop; });
            });
        }
        while (ready.load() < N * 8)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        auto s1 = Snap();
        ReportDelta("8x OS threads + ExtraWorkSpace (per tenant)", s0, s1, N);
        {
            std::lock_guard<std::mutex> lk(mtx);
            stop = true;
        }
        cv.notify_all();
        for (auto &t : threads)
            t.join();
    }
    {
        auto s0 = Snap();
        std::vector<std::unique_ptr<COMMON::LocalVersionMap>> v;
        for (int i = 0; i < N * 2; ++i)
        {
            auto vm = std::make_unique<COMMON::LocalVersionMap>();
            for (int k = 0; k < 2604; ++k)
            {
                SizeType id = k;
                uint8_t ver = 0;
                vm->SetVersion(id, ver);
            }
            v.push_back(std::move(vm));
        }
        auto s1 = Snap();
        ReportDelta("2x LocalVersionMap (2604 entries)", s0, s1, N);
    }
    {
        auto s0 = Snap();
        std::vector<std::shared_ptr<VectorIndex>> indices;
        std::string dir0 = "/datadisk/sptag-backends-bdc176fc/sift10m-1024-20261127/skewed-1024-rocksdb";
        SPANN::TenantIndexManager::Limits limits;
        limits.maxTenants = 2048;
        limits.maxVectorsPerTenant = 1000000;
        limits.maxResidentTenants = 128;
        limits.cacheBytes = 64ULL << 20;
        limits.posting.storage = Storage::ROCKSDBIO;
        std::unique_ptr<SPANN::TenantIndexManager> mgr;
        SPANN::TenantIndexManager::Open(dir0, limits, mgr);
        auto sOpen = Snap();
        ByteArray q = ByteArray::Alloc(128);
        std::memset(q.Data(), 1, 128);
        std::vector<BasicResult> r;
        for (int i = 64; i < 64 + N; ++i)
        {
            std::ostringstream oss;
            oss << "t" << std::setw(4) << std::setfill('0') << i;
            mgr->Search(oss.str(), q, 5, r, VectorValueType::UInt8, 128);
        }
        auto sLoaded = Snap();
        ReportDelta("Full loaded small tenant (actual Search)", sOpen, sLoaded, N);
        mgr->Close();
    }
    return 0;
}
