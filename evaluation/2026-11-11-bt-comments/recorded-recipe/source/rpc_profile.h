#pragma once
#include <array>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>
#include <sched.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace RPCProfile
{
inline uint64_t Now()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}
inline uint64_t CPU()
{
    timespec stamp;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &stamp);
    return uint64_t(stamp.tv_sec) * 1000000000 + stamp.tv_nsec;
}
inline thread_local int phase = -1, worker = -1, query = -1;
inline thread_local uint64_t enqueued = 0, received = 0, decoded = 0;
struct Row
{
    char kind;
    uint64_t resource = 0;
    int phase = RPCProfile::phase, worker = RPCProfile::worker, query = RPCProfile::query;
    long tid = syscall(SYS_gettid);
    int cpu = sched_getcpu(), endCPU = -1;
    uint64_t cpuNS = 0;
    std::array<uint64_t, 7> t{};
};
struct Store
{
    std::mutex mutex;
    std::vector<Row> rows;
    Store() { rows.reserve(200000); }
    void Add(const Row &row)
    {
        std::lock_guard<std::mutex> lock(mutex);
        rows.push_back(row);
    }
    ~Store()
    {
        const char *path = std::getenv("RPC_PROFILE_CSV");
        if (!path)
            return;
        std::ofstream out(path);
        out << "kind,resource,phase,worker,query,tid,cpu,end_cpu,cpu_ns,t0,t1,t2,t3,t4,t5,t6\n";
        for (const auto &row : rows)
        {
            out << row.kind << "," << row.resource << "," << row.phase << "," << row.worker << ","
                << row.query << "," << row.tid << "," << row.cpu << "," << row.endCPU << "," << row.cpuNS;
            for (auto stamp : row.t)
                out << "," << stamp;
            out << "\n";
        }
    }
};
inline Store store;
} // namespace RPCProfile
