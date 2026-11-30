// Standalone in-process benchmark for SIFT10M with 1024+ tenants.
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/TenantIndexManager.h"
#include "inc/Core/VectorIndex.h"
#include "inc/Helper/SimpleIniReader.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace SPTAG;
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

namespace
{

void Check(ErrorCode status, const std::string &ctx = "")
{
    if (status != ErrorCode::Success)
        throw std::runtime_error((ctx.empty() ? "" : ctx + ": ") + "SPTAG status " +
                                 std::to_string(static_cast<int>(status)));
}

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

struct ProcIO
{
    uint64_t readBytes = 0;
    uint64_t writeBytes = 0;
    uint64_t rchar = 0;
};

ProcIO ReadProcIO()
{
    ProcIO io;
    std::ifstream in("/proc/self/io");
    std::string key;
    uint64_t val = 0;
    while (in >> key >> val)
    {
        if (key == "read_bytes:")
            io.readBytes = val;
        else if (key == "write_bytes:")
            io.writeBytes = val;
        else if (key == "rchar:")
            io.rchar = val;
    }
    return io;
}

uint64_t DirectoryBytes(const fs::path &dir)
{
    uint64_t total = 0;
    if (!fs::exists(dir))
        return 0;
    for (const auto &entry : fs::recursive_directory_iterator(dir))
    {
        if (entry.is_regular_file())
            total += entry.file_size();
    }
    return total;
}

struct Vectors
{
    int32_t count = 0;
    int32_t dimension = 0;
    ByteArray data;

    explicit Vectors(const std::string &path)
    {
        std::ifstream in(path, std::ios::binary);
        in.read(reinterpret_cast<char *>(&count), 4);
        in.read(reinterpret_cast<char *>(&dimension), 4);
        if (!in || count <= 0 || dimension != 128)
            throw std::runtime_error("Invalid u8bin header: " + path);
        uint64_t expected = 8ULL + uint64_t(count) * uint64_t(dimension);
        if (fs::file_size(path) != expected)
            throw std::runtime_error("Unexpected file size: " + path);
        data = ByteArray::Alloc(uint64_t(count) * uint64_t(dimension));
        in.read(reinterpret_cast<char *>(data.Data()), data.Length());
        if (!in)
            throw std::runtime_error("Incomplete vector read: " + path);
    }

    ByteArray Slice(int64_t start, int64_t rows) const
    {
        if (start < 0 || rows < 1 || start + rows > count)
            throw std::runtime_error("Slice out of bounds");
        return ByteArray(data.Data() + uint64_t(start) * dimension, uint64_t(rows) * dimension, false);
    }

    const uint8_t *Ptr(int64_t id) const { return data.Data() + uint64_t(id) * dimension; }
};

struct Partition
{
    std::string name;
    int64_t offset;
    int64_t count;
    std::string tier;
};

std::string TenantName(int idx)
{
    std::ostringstream oss;
    oss << "t" << std::setw(4) << std::setfill('0') << idx;
    return oss.str();
}

std::vector<Partition> MakePartitions(const std::string &layout, int numTenants, int64_t totalVectors)
{
    std::vector<Partition> parts;
    if (layout == "uniform")
    {
        int64_t base = totalVectors / numTenants;
        int64_t rem = totalVectors % numTenants;
        int64_t off = 0;
        for (int i = 0; i < numTenants; ++i)
        {
            int64_t c = base + (i < rem ? 1 : 0);
            parts.push_back({TenantName(i), off, c, "uniform"});
            off += c;
        }
    }
    else if (layout == "skewed")
    {
        if (numTenants != 1024 || totalVectors != 10000000)
            throw std::runtime_error("skewed layout requires numTenants=1024 and totalVectors=10000000");
        // 8 large (500K = 4.0M), 56 medium (62.5K = 3.5M), 960 small (~2604 = 2.5M)
        int64_t off = 0;
        for (int i = 0; i < 8; ++i)
        {
            parts.push_back({TenantName(i), off, 500000, "large"});
            off += 500000;
        }
        for (int i = 8; i < 64; ++i)
        {
            parts.push_back({TenantName(i), off, 62500, "medium"});
            off += 62500;
        }
        int64_t smallTotal = totalVectors - off; // 2,500,000
        int smallN = 960;
        int64_t sBase = smallTotal / smallN; // 2604
        int64_t sRem = smallTotal % smallN;  // 160
        for (int i = 0; i < smallN; ++i)
        {
            int64_t c = sBase + (i < sRem ? 1 : 0);
            parts.push_back({TenantName(64 + i), off, c, "small"});
            off += c;
        }
    }
    else if (layout == "smoke")
    {
        // 4 tenants matching representative sizes from uniform and skewed layouts
        std::vector<std::pair<int64_t, std::string>> spec = {
            {2604, "small"}, {9765, "uniform10k"}, {62500, "medium"}, {500000, "large"}};
        int64_t off = 0;
        for (int i = 0; i < int(spec.size()); ++i)
        {
            parts.push_back({TenantName(i), off, spec[i].first, spec[i].second});
            off += spec[i].first;
        }
    }
    else
    {
        throw std::runtime_error("Unknown layout: " + layout);
    }
    return parts;
}

uint32_t L2SqU8(const uint8_t *a, const uint8_t *b, int dim)
{
    uint32_t sum = 0;
    for (int i = 0; i < dim; ++i)
    {
        int32_t d = int32_t(a[i]) - int32_t(b[i]);
        sum += uint32_t(d * d);
    }
    return sum;
}

double ComputeRecallSample(const Vectors &base, const Vectors &queries, const std::vector<Partition> &parts,
                           const std::vector<int> &queryTenants, const std::vector<std::vector<BasicResult>> &results,
                           int k, int maxSamples)
{
    int nq = int(queryTenants.size());
    int step = std::max(1, nq / maxSamples);
    double hits = 0.0;
    int checked = 0;
    for (int q = 0; q < nq; q += step)
    {
        const auto &p = parts[queryTenants[q]];
        const uint8_t *qptr = queries.Ptr(q % queries.count);
        std::vector<uint32_t> dists(p.count);
        for (int64_t i = 0; i < p.count; ++i)
            dists[i] = L2SqU8(qptr, base.Ptr(p.offset + i), 128);
        std::nth_element(dists.begin(), dists.begin() + k, dists.end());
        uint32_t kthDist = *std::max_element(dists.begin(), dists.begin() + k);

        int qhits = 0;
        for (int r = 0; r < int(results[q].size()) && r < k; ++r)
        {
            int vid = results[q][r].VID;
            if (vid >= 0 && vid < p.count)
            {
                uint32_t d = L2SqU8(qptr, base.Ptr(p.offset + vid), 128);
                if (d <= kthDist)
                    ++qhits;
            }
        }
        hits += double(qhits) / k;
        ++checked;
    }
    return checked ? hits / checked : 0.0;
}

int CmdBuild(int argc, char **argv)
{
    std::string root, vectorsPath, configPath, layout = "uniform", outCsv;
    int numTenants = 1024;
    int maxResident = 1024;
    uint64_t cacheMiB = 3072;
    std::string backend = "rocksdb";

    for (int i = 2; i < argc; ++i)
    {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc)
                throw std::runtime_error("Missing value for " + arg);
            return argv[++i];
        };
        if (arg == "--root")
            root = next();
        else if (arg == "--vectors")
            vectorsPath = next();
        else if (arg == "--config")
            configPath = next();
        else if (arg == "--layout")
            layout = next();
        else if (arg == "--tenants")
            numTenants = std::stoi(next());
        else if (arg == "--max-resident")
            maxResident = std::stoi(next());
        else if (arg == "--cache-mib")
            cacheMiB = std::stoull(next());
        else if (arg == "--backend")
            backend = next();
        else if (arg == "--out-csv")
            outCsv = next();
        else
            throw std::runtime_error("Unknown arg: " + arg);
    }

    if (fs::exists(root))
        throw std::runtime_error("Build root already exists: " + root);

    Helper::IniReader profile;
    const Helper::IniReader *profilePtr = nullptr;
    if (!configPath.empty())
    {
        Check(profile.LoadIniFile(configPath), "LoadIniFile");
        profilePtr = &profile;
    }

    std::cout << "[build] Loading vectors from " << vectorsPath << " ..." << std::endl;
    Vectors vecs(vectorsPath);
    auto parts = MakePartitions(layout, numTenants, vecs.count);
    std::cout << "[build] Layout=" << layout << " tenants=" << parts.size() << " backend=" << backend
              << " maxResident=" << maxResident << " rss_mb=" << ReadRssMiB() << std::endl;

    SPANN::TenantIndexManager::Limits limits;
    limits.maxTenants = std::max<size_t>(2048, parts.size() + 64);
    limits.maxVectorsPerTenant = 1000000;
    limits.maxResidentTenants = maxResident;
    limits.cacheBytes = cacheMiB << 20;
    if (backend == "rocksdb")
        limits.posting.storage = Storage::ROCKSDBIO;
    else if (backend == "fileio")
        limits.posting.storage = Storage::FILEIO;
    else
        throw std::runtime_error("Unsupported backend: " + backend);

    std::unique_ptr<SPANN::TenantIndexManager> mgr;
    auto t0 = Clock::now();
    Check(SPANN::TenantIndexManager::Open(root, limits, mgr), "Open");

    std::vector<double> buildMs(parts.size(), 0.0);
    for (size_t i = 0; i < parts.size(); ++i)
    {
        const auto &p = parts[i];
        auto s = Clock::now();
        Check(mgr->Create(p.name, VectorValueType::UInt8, 128, DistCalcMethod::L2, vecs.Slice(p.offset, p.count),
                          SizeType(p.count), IndexAlgoType::Undefined, 0, profilePtr),
              "Create " + p.name);
        buildMs[i] = std::chrono::duration<double, std::milli>(Clock::now() - s).count();
        if ((i + 1) % 64 == 0 || i + 1 == parts.size())
        {
            double elapsed = std::chrono::duration<double>(Clock::now() - t0).count();
            std::cout << "[build] " << (i + 1) << "/" << parts.size() << " elapsed=" << std::fixed
                      << std::setprecision(1) << elapsed << "s rss_mb=" << ReadRssMiB() << std::endl;
        }
    }
    double totalCreateS = std::chrono::duration<double>(Clock::now() - t0).count();
    double rssBeforeCkpt = ReadRssMiB();

    auto tCkpt = Clock::now();
    Check(mgr->Checkpoint(), "Checkpoint");
    double ckptS = std::chrono::duration<double>(Clock::now() - tCkpt).count();
    double rssAfterCkpt = ReadRssMiB();

    SPANN::TenantIndexManager::NodeStats nstats;
    std::vector<SPANN::TenantIndexManager::TenantStats> tstats;
    mgr->GetStats(nstats, tstats);

    std::map<std::string, SPANN::TenantIndexManager::TenantStats> byName;
    for (const auto &ts : tstats)
        byName[ts.name] = ts;

    if (!outCsv.empty())
    {
        std::ofstream out(outCsv);
        out << "tenant,tier,vectors,build_ms,snapshot_bytes,loads,evictions\n";
        for (size_t i = 0; i < parts.size(); ++i)
        {
            const auto &ts = byName[parts[i].name];
            out << parts[i].name << "," << parts[i].tier << "," << parts[i].count << "," << std::fixed
                << std::setprecision(2) << buildMs[i] << "," << ts.snapshotBytes << "," << ts.loads << ","
                << ts.evictions << "\n";
        }
    }

    auto tClose = Clock::now();
    Check(mgr->Close(), "Close");
    double closeS = std::chrono::duration<double>(Clock::now() - tClose).count();
    uint64_t diskBytes = DirectoryBytes(root);

    std::cout << "BUILD_SUMMARY layout=" << layout << " backend=" << backend << " tenants=" << parts.size()
              << " create_s=" << std::fixed << std::setprecision(2) << totalCreateS << " checkpoint_s=" << ckptS
              << " close_s=" << closeS << " rss_before_ckpt_mb=" << rssBeforeCkpt
              << " rss_after_ckpt_mb=" << rssAfterCkpt << " resident_tenants=" << nstats.residentTenants
              << " resident_bytes=" << nstats.residentBytes << " disk_bytes=" << diskBytes << std::endl;
    return 0;
}

std::vector<int> BuildQueryRouting(int numQueries, int activeTenants, const std::string &routing,
                                   const std::vector<Partition> &parts)
{
    std::vector<int> targets(numQueries);
    std::mt19937_64 rng(20261127);
    if (routing == "uniform")
    {
        for (int q = 0; q < numQueries; ++q)
            targets[q] = q % activeTenants;
        std::shuffle(targets.begin(), targets.end(), rng);
    }
    else if (routing == "zipf1")
    {
        std::vector<double> weights(activeTenants);
        for (int i = 0; i < activeTenants; ++i)
            weights[i] = 1.0 / std::pow(double(i + 1), 1.0);
        std::discrete_distribution<int> dist(weights.begin(), weights.end());
        for (int q = 0; q < numQueries; ++q)
            targets[q] = dist(rng);
    }
    else if (routing == "hot80_20")
    {
        // 80% queries hit top 10% tenants, 20% hit remaining 90%
        int hotN = std::max(1, activeTenants / 10);
        std::uniform_real_distribution<double> u01(0.0, 1.0);
        std::uniform_int_distribution<int> hotDist(0, hotN - 1);
        std::uniform_int_distribution<int> coldDist(hotN, std::max(hotN, activeTenants - 1));
        for (int q = 0; q < numQueries; ++q)
            targets[q] = (u01(rng) < 0.80 || hotN >= activeTenants) ? hotDist(rng) : coldDist(rng);
    }
    else if (routing == "small_only")
    {
        // Route only across small tenants (indices [64, 1024) in skewed layout)
        int start = std::min(64, activeTenants - 1);
        int span = std::max(1, activeTenants - start);
        for (int q = 0; q < numQueries; ++q)
            targets[q] = start + (q % span);
        std::shuffle(targets.begin(), targets.end(), rng);
    }
    else if (routing == "large_only")
    {
        // Route only across large tenants (indices [0, 8) in skewed layout)
        int span = std::min(8, activeTenants);
        for (int q = 0; q < numQueries; ++q)
            targets[q] = q % span;
        std::shuffle(targets.begin(), targets.end(), rng);
    }
    else
    {
        throw std::runtime_error("Unknown routing: " + routing);
    }
    return targets;
}

int CmdQuery(int argc, char **argv)
{
    std::string root, queriesPath, vectorsPath, layout = "uniform", routing = "uniform", label = "run";
    int numTenants = 1024;
    int activeTenants = 1024;
    int maxResident = 1024;
    uint64_t maxResidentBytes = 0;
    uint64_t cacheMiB = 3072;
    int threads = 16;
    int warmupQueries = 10000;
    int measureQueries = 10000;
    int rounds = 2;
    int topK = 5;
    bool preload = false;
    bool verifyRecall = false;
    std::string backend = "rocksdb";

    for (int i = 2; i < argc; ++i)
    {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc)
                throw std::runtime_error("Missing value for " + arg);
            return argv[++i];
        };
        if (arg == "--root")
            root = next();
        else if (arg == "--queries")
            queriesPath = next();
        else if (arg == "--vectors")
            vectorsPath = next();
        else if (arg == "--layout")
            layout = next();
        else if (arg == "--tenants")
            numTenants = std::stoi(next());
        else if (arg == "--active-tenants")
            activeTenants = std::stoi(next());
        else if (arg == "--max-resident")
            maxResident = std::stoi(next());
        else if (arg == "--max-resident-bytes")
            maxResidentBytes = std::stoull(next());
        else if (arg == "--cache-mib")
            cacheMiB = std::stoull(next());
        else if (arg == "--threads")
            threads = std::stoi(next());
        else if (arg == "--warmup")
            warmupQueries = std::stoi(next());
        else if (arg == "--measure")
            measureQueries = std::stoi(next());
        else if (arg == "--rounds")
            rounds = std::stoi(next());
        else if (arg == "--routing")
            routing = next();
        else if (arg == "--preload")
            preload = (std::stoi(next()) != 0);
        else if (arg == "--verify-recall")
            verifyRecall = (std::stoi(next()) != 0);
        else if (arg == "--backend")
            backend = next();
        else if (arg == "--label")
            label = next();
        else
            throw std::runtime_error("Unknown arg: " + arg);
    }

    Vectors queries(queriesPath);
    std::unique_ptr<Vectors> baseVecs;
    std::vector<Partition> parts;
    if (verifyRecall)
    {
        if (vectorsPath.empty())
            throw std::runtime_error("--verify-recall requires --vectors");
        baseVecs = std::make_unique<Vectors>(vectorsPath);
        parts = MakePartitions(layout, numTenants, baseVecs->count);
    }
    else
    {
        parts = MakePartitions(layout, numTenants, 10000000);
    }

    SPANN::TenantIndexManager::Limits limits;
    limits.maxTenants = std::max<size_t>(2048, numTenants + 64);
    limits.maxVectorsPerTenant = 1000000;
    limits.maxResidentTenants = maxResident;
    limits.maxResidentBytes = maxResidentBytes;
    limits.cacheBytes = cacheMiB << 20;
    if (backend == "rocksdb")
        limits.posting.storage = Storage::ROCKSDBIO;
    else if (backend == "fileio")
        limits.posting.storage = Storage::FILEIO;
    else
        throw std::runtime_error("Unsupported backend: " + backend);

    double rssBeforeOpen = ReadRssMiB();
    auto tOpen = Clock::now();
    std::unique_ptr<SPANN::TenantIndexManager> mgr;
    Check(SPANN::TenantIndexManager::Open(root, limits, mgr), "Open");
    double openMs = std::chrono::duration<double, std::milli>(Clock::now() - tOpen).count();
    double rssAfterOpen = ReadRssMiB();

    double preloadMs = 0.0;
    if (preload)
    {
        auto tPre = Clock::now();
        std::atomic<int> nextIdx{0};
        std::atomic<int> preErr{0};
        std::vector<std::thread> workers;
        for (int t = 0; t < std::min(threads, activeTenants); ++t)
        {
            workers.emplace_back([&] {
                std::vector<BasicResult> res;
                for (int idx = nextIdx++; idx < activeTenants; idx = nextIdx++)
                {
                    if (mgr->Search(parts[idx].name, queries.Slice(idx % queries.count, 1), topK, res,
                                    VectorValueType::UInt8, 128) != ErrorCode::Success)
                        ++preErr;
                }
            });
        }
        for (auto &w : workers)
            w.join();
        preloadMs = std::chrono::duration<double, std::milli>(Clock::now() - tPre).count();
        if (preErr.load() > 0)
            throw std::runtime_error("Preload errors: " + std::to_string(preErr.load()));
    }
    double rssAfterPreload = ReadRssMiB();

    auto runPass = [&](const std::vector<int> &targets, std::vector<double> &latMs,
                       std::vector<std::vector<BasicResult>> *outResults, ProcIO &deltaIO) -> std::pair<double, int> {
        int nq = int(targets.size());
        latMs.assign(nq, 0.0);
        if (outResults)
            outResults->assign(nq, {});
        std::atomic<int> nextQ{0};
        std::atomic<int> errs{0};
        auto ioBefore = ReadProcIO();
        auto t0 = Clock::now();
        std::vector<std::thread> workers;
        for (int t = 0; t < threads; ++t)
        {
            workers.emplace_back([&] {
                std::vector<BasicResult> res;
                for (int q = nextQ++; q < nq; q = nextQ++)
                {
                    auto qs = Clock::now();
                    auto st = mgr->Search(parts[targets[q]].name, queries.Slice(q % queries.count, 1), topK, res,
                                          VectorValueType::UInt8, 128);
                    latMs[q] = std::chrono::duration<double, std::milli>(Clock::now() - qs).count();
                    if (st != ErrorCode::Success)
                        ++errs;
                    else if (outResults)
                        (*outResults)[q] = res;
                }
            });
        }
        for (auto &w : workers)
            w.join();
        double elapsedS = std::chrono::duration<double>(Clock::now() - t0).count();
        auto ioAfter = ReadProcIO();
        deltaIO.readBytes = ioAfter.readBytes - ioBefore.readBytes;
        deltaIO.writeBytes = ioAfter.writeBytes - ioBefore.writeBytes;
        deltaIO.rchar = ioAfter.rchar - ioBefore.rchar;
        return {elapsedS, errs.load()};
    };

    auto sumStats = [&]() {
        SPANN::TenantIndexManager::NodeStats ns;
        std::vector<SPANN::TenantIndexManager::TenantStats> ts;
        mgr->GetStats(ns, ts);
        uint64_t hits = 0, misses = 0, loads = 0, evicts = 0;
        double loadMsSum = 0, evictMsSum = 0;
        int loadCnt = 0, evictCnt = 0;
        for (const auto &t : ts)
        {
            hits += t.cacheHits;
            misses += t.cacheMisses;
            loads += t.loads;
            evicts += t.evictions;
            if (t.lastLoadMs > 0)
            {
                loadMsSum += t.lastLoadMs;
                ++loadCnt;
            }
            if (t.lastEvictionMs > 0)
            {
                evictMsSum += t.lastEvictionMs;
                ++evictCnt;
            }
        }
        return std::make_tuple(ns, hits, misses, loads, evicts, loadCnt ? loadMsSum / loadCnt : 0.0,
                               evictCnt ? evictMsSum / evictCnt : 0.0);
    };

    auto warmTargets = BuildQueryRouting(warmupQueries, activeTenants, routing, parts);
    auto measTargets = BuildQueryRouting(measureQueries, activeTenants, routing, parts);

    // Warmup
    if (warmupQueries > 0)
    {
        std::vector<double> wlat;
        ProcIO wio;
        auto [ws, werr] = runPass(warmTargets, wlat, nullptr, wio);
        if (werr > 0)
            std::cerr << "[warn] warmup errors=" << werr << std::endl;
    }

    for (int r = 1; r <= rounds; ++r)
    {
        auto [ns0, h0, m0, l0, e0, lm0, em0] = sumStats();
        std::vector<double> latMs;
        std::vector<std::vector<BasicResult>> results;
        ProcIO dio;
        auto [elapsedS, errs] = runPass(measTargets, latMs, (verifyRecall && r == 1) ? &results : nullptr, dio);
        auto [ns1, h1, m1, l1, e1, lm1, em1] = sumStats();

        std::sort(latMs.begin(), latMs.end());
        auto pct = [&](double p) { return latMs[std::min(latMs.size() - 1, size_t(p * latMs.size()))]; };
        double qps = measureQueries / elapsedS;
        double recall = -1.0;
        if (verifyRecall && r == 1)
            recall = ComputeRecallSample(*baseVecs, queries, parts, measTargets, results, topK, 300);

        uint64_t dh = h1 - h0, dm = m1 - m0, dl = l1 - l0, de = e1 - e0;
        double hitRate = (dh + dm) ? double(dh) / double(dh + dm) : 1.0;

        std::cout << "QUERY_RESULT label=" << label << " round=" << r << " layout=" << layout
                  << " active=" << activeTenants << " max_res=" << maxResident << " routing=" << routing
                  << " threads=" << threads << " queries=" << measureQueries << " errors=" << errs
                  << " elapsed_s=" << std::fixed << std::setprecision(3) << elapsedS << " qps=" << std::setprecision(1)
                  << qps << " p50_ms=" << std::setprecision(2) << pct(0.50) << " p95_ms=" << pct(0.95)
                  << " p99_ms=" << pct(0.99) << " max_ms=" << latMs.back() << " recall5=" << std::setprecision(4)
                  << recall << " open_ms=" << std::setprecision(1) << openMs << " preload_ms=" << preloadMs
                  << " rss_open_mb=" << rssAfterOpen << " rss_pre_mb=" << rssAfterPreload
                  << " rss_end_mb=" << ReadRssMiB() << " res_tenants=" << ns1.residentTenants
                  << " res_bytes=" << ns1.residentBytes << " dhits=" << dh << " dmisses=" << dm
                  << " hit_rate=" << std::setprecision(4) << hitRate << " dloads=" << dl << " devicts=" << de
                  << " avg_load_ms=" << std::setprecision(2) << lm1 << " avg_evict_ms=" << em1
                  << " read_bytes=" << dio.readBytes << " write_bytes=" << dio.writeBytes << std::endl;
    }

    Check(mgr->Close(), "Close");
    return 0;
}

} // namespace

int main(int argc, char **argv)
{
    try
    {
        if (argc < 2)
            throw std::runtime_error("Usage: bench_1024 <build|query> ...");
        std::string cmd = argv[1];
        if (cmd == "build")
            return CmdBuild(argc, argv);
        if (cmd == "query")
            return CmdQuery(argc, argv);
        throw std::runtime_error("Unknown command: " + cmd);
    }
    catch (const std::exception &ex)
    {
        std::cerr << "FATAL: " << ex.what() << std::endl;
        return 1;
    }
}
