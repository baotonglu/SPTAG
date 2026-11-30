#define main RecordedBenchmarkMain
#include "/home/baotonglu/SPTAG/evaluation/2026-11-10-tenant-serving/recorded-recipe/tenant_perf-serving.cpp"
#undef main
#include <csignal>
#include <ucontext.h>
#include <sys/syscall.h>
#include <rocksdb/perf_context.h>
#include <rocksdb/iostats_context.h>

namespace HotSample {
struct Trace {
    size_t used = 0;
    std::array<uintptr_t, 40000> pc{};
};
std::array<Trace, 16> traces;
thread_local Trace *active = nullptr;
void Signal(int, siginfo_t *, void *context)
{
    if (active && active->used < active->pc.size())
        active->pc[active->used++] = static_cast<ucontext_t *>(context)->uc_mcontext.gregs[REG_RIP];
}
void Install()
{
    struct sigaction action{};
    action.sa_sigaction = Signal;
    action.sa_flags = SA_SIGINFO | SA_RESTART;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGPROF, &action, nullptr))
        throw std::runtime_error("sigaction failed");
}
timer_t Begin(int worker)
{
    active = &traces[worker];
    sigevent event{};
    event.sigev_notify = SIGEV_THREAD_ID;
    event.sigev_signo = SIGPROF;
    event._sigev_un._tid = syscall(SYS_gettid);
    timer_t timer;
    if (timer_create(CLOCK_THREAD_CPUTIME_ID, &event, &timer))
        throw std::runtime_error("thread CPU timer unavailable");
    itimerspec interval{};
    interval.it_value.tv_nsec = interval.it_interval.tv_nsec = 1000000;
    if (timer_settime(timer, 0, &interval, nullptr))
        throw std::runtime_error("timer_settime failed");
    return timer;
}
}

#ifdef HOT70_BATCH_MAIN
std::unique_ptr<Engine> cachedEngine;
int DiagnosticTrialMain(int argc, char **argv)
#else
int main(int argc, char **argv)
#endif
{
    try {
        if (argc != 8)
            throw std::runtime_error("diagnose NODE OUTPUT THREADS MIX QUERIES_PER_WORKER STATS SAMPLE");
        const std::string root = argv[1], output = argv[2], mix = argv[4];
        const int threads = std::stoi(argv[3]), count = std::stoi(argv[5]);
        const bool statsEnabled = std::stoi(argv[6]), sample = std::stoi(argv[7]);
        if (threads < 1 || threads > 16 || count < 1 || (mix != "uniform" && mix != "hot"))
            throw std::runtime_error("invalid arguments");
        if (std::filesystem::exists(output))
            throw std::runtime_error("existing output");
#ifdef HOT70_BATCH_MAIN
        if (!cachedEngine) {
            cachedEngine = std::make_unique<Engine>();
            cachedEngine->Open("direct", root, 32);
        }
        Engine &engine = *cachedEngine;
#else
        Engine engine;
        engine.Open("direct", root, 32);
#endif
        Vectors queries(std::string(std::getenv("HOT_QUERIES")));
        std::vector<std::vector<int32_t>> trace(16, std::vector<int32_t>(10000));
        std::ifstream input(std::getenv("TENANT_PERF_TRACE"), std::ios::binary);
        int32_t n, length;
        input.read(reinterpret_cast<char *>(&n), 4);
        input.read(reinterpret_cast<char *>(&length), 4);
        if (n != 16 || length != 10000)
            throw std::runtime_error("unexpected trace shape");
        for (auto &row : trace)
            input.read(reinterpret_cast<char *>(row.data()), row.size() * sizeof(int32_t));
        if (!input)
            throw std::runtime_error("truncated trace");
        std::vector<std::shared_ptr<SPANN::Index<std::uint8_t>>> indexes;
        for (const auto &[name, index] : engine.directIndexes)
            indexes.push_back(std::dynamic_pointer_cast<SPANN::Index<std::uint8_t>>(index));
        if (indexes.size() != 32)
            throw std::runtime_error("expected 32 indexes");
        struct Row {
            int tenant, query, scanned, postings, pages, vectors;
            uint64_t wall, cpu, hash, hits, blobHits, bytes, mutex;
            double head, read, scan, setup;
        };
        std::vector<std::vector<Row>> rows(threads);
        std::mutex mutex;
        std::condition_variable changed;
        int ready = 0;
        bool go = false;
        std::vector<std::thread> workers;
        HotSample::Install();
        const auto warmupEnd = Clock::now() + std::chrono::seconds(
            std::getenv("HOT70_BATCH_MAIN_WARMUP") ? 2 : 4);
        for (int t = 0; t < threads; ++t) {
            rows[t].reserve(count);
            workers.emplace_back([&, t] {
                std::mt19937 rng(20261104 + t);
                std::vector<double> weights(32, 1);
                if (mix == "hot")
                    weights[0] = (7.0 / 3) * 31;
                std::discrete_distribution<int> tenantID(weights.begin(), weights.end());
                size_t offset = 0;
                do {
                    QueryResult query(queries.Row(trace[t][offset++ % 10000]).Data(), 5, false);
                    Check(indexes[tenantID(rng)]->SearchIndex(query));
                } while (Clock::now() < warmupEnd);
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    ++ready;
                    changed.notify_all();
                    changed.wait(lock, [&] { return go; });
                }
                rng.seed(20261104 + t);
                if (statsEnabled)
                    rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTime);
                timer_t timer{};
                if (sample)
                    timer = HotSample::Begin(t);
                for (int i = 0; i < count; ++i) {
                    const int tenant = tenantID(rng), qid = trace[t][i % 10000];
                    QueryResult query(queries.Row(qid).Data(), 5, false);
                    SPANN::SearchStats stats;
                    auto *perf = rocksdb::get_perf_context();
                    auto *io = rocksdb::get_iostats_context();
                    if (statsEnabled) {
                        perf->Reset();
                        io->Reset();
                    }
                    timespec before{}, after{};
                    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &before);
                    const auto started = Clock::now();
                    Check(indexes[tenant]->SearchIndex(query, statsEnabled ? &stats : nullptr));
                    const auto stopped = Clock::now();
                    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &after);
                    uint64_t hash = 1469598103934665603ULL;
                    for (int rank = 0; rank < 5; ++rank) {
                        auto *result = query.GetResult(rank);
                        uint32_t distance;
                        memcpy(&distance, &result->Dist, sizeof(distance));
                        hash = (hash ^ uint32_t(result->VID)) * 1099511628211ULL;
                        hash = (hash ^ distance) * 1099511628211ULL;
                    }
                    int postings = 0;
                    for (auto number : stats.m_layerPostingCount)
                        postings += number;
                    if (statsEnabled && postings == 0)
                        throw std::runtime_error("missing SearchStats: reject invalid diagnostic");
                    rows[t].push_back({tenant, qid, int(query.GetScanned()), postings,
                        stats.m_diskIOCount, stats.m_totalListElementsCount,
                        uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(stopped-started).count()),
                        uint64_t((after.tv_sec-before.tv_sec)*1000000000LL+after.tv_nsec-before.tv_nsec),
                        hash, statsEnabled ? perf->block_cache_hit_count : 0,
                        statsEnabled ? perf->blob_cache_hit_count : 0,
                        statsEnabled ? io->bytes_read : 0,
                        statsEnabled ? perf->db_mutex_lock_nanos : 0,
                        stats.m_totalSearchLatency-stats.m_exLatency, stats.m_diskReadLatency,
                        stats.m_compLatency, stats.m_exSetUpLatency});
                }
                if (sample) {
                    timer_delete(timer);
                    HotSample::active = nullptr;
                }
            });
        }
        {
            std::unique_lock<std::mutex> lock(mutex);
            changed.wait(lock, [&] { return ready == threads; });
            go = true;
        }
        const auto started = Clock::now();
        changed.notify_all();
        for (auto &worker : workers)
            worker.join();
        const double seconds = std::chrono::duration<double>(Clock::now()-started).count();
        std::ofstream out(output);
        out << "worker,request,tenant,query,scanned,postings,pages,vectors,wall_ns,cpu_ns,hash,block_hits,blob_hits,fs_bytes,db_mutex_ns,head_ms,read_ms,scan_ms,setup_ms\n";
        out << std::setprecision(12);
        for (int t = 0; t < threads; ++t)
            for (int i = 0; i < count; ++i) {
                const auto &r = rows[t][i];
                out << t << "," << i << "," << r.tenant << "," << r.query << "," << r.scanned << ","
                    << r.postings << "," << r.pages << "," << r.vectors << "," << r.wall << ","
                    << r.cpu << "," << r.hash << "," << r.hits << "," << r.blobHits << "," << r.bytes
                    << "," << r.mutex << "," << r.head << "," << r.read << "," << r.scan << "," << r.setup << "\n";
            }
        if (sample) {
            std::ofstream samples(output + ".samples");
            samples << "worker,ip\n";
            for (int t = 0; t < threads; ++t)
                for (size_t i = 0; i < HotSample::traces[t].used; ++i)
                    samples << t << "," << std::hex << HotSample::traces[t].pc[i] << std::dec << "\n";
            std::ifstream maps("/proc/self/maps");
            std::ofstream(output + ".maps") << maps.rdbuf();
        }
        std::cout << "completed=" << threads*count << " seconds=" << seconds
                  << " qps=" << threads*count/seconds << "\n";
        engine.node.reset();
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\n";
        return 1;
    }
}
