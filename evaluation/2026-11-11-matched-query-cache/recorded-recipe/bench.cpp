#define main RecordedMain
#include "/home/baotonglu/SPTAG/evaluation/2026-11-10-tenant-serving/recorded-recipe/tenant_perf-serving.cpp"
#undef main
#include <cmath>
#include <fcntl.h>
#include <unistd.h>

struct Batch
{
    std::vector<float> latencies;
    std::vector<QueryResult> results;
    std::vector<SPANN::SearchStats> stats;
    int64_t elapsedUs;
    float elapsedSeconds;
    float qps;
};

#include "historical-timing.h"

uint64_t ProcessReads()
{
    std::ifstream input("/proc/self/io");
    std::string key;
    uint64_t value;
    while (input >> key >> value)
        if (key == "read_bytes:")
            return value;
    throw std::runtime_error("Cannot read process I/O accounting");
}

int main(int argc, char **argv)
{
    try
    {
        if (argc != 4 || std::filesystem::exists(argv[3]))
            throw std::runtime_error("bench INDEX QUERIES NEW_OUTPUT_DIRECTORY");
        Vectors input(argv[2]);
        if (input.count != 200)
            throw std::runtime_error("Expected exactly the historical first200 queries");
        auto queries = std::make_shared<BasicVectorSet>(input.data, VectorValueType::UInt8, 128, 200);
        std::shared_ptr<VectorSet> queryset = queries;
        std::shared_ptr<VectorIndex> index;
        Check(VectorIndex::LoadIndex(argv[1], index));
        if (!dynamic_cast<SPANN::Index<std::uint8_t> *>(index.get()))
            throw std::runtime_error("Expected native UInt8 SPANN");
        std::filesystem::create_directory(argv[3]);
        std::ofstream summary(std::string(argv[3]) + "/batches.csv");
        std::ofstream raw(std::string(argv[3]) + "/queries.csv");
        std::ofstream answers(std::string(argv[3]) + "/answers.csv");
        summary.exceptions(std::ios::badbit | std::ios::failbit);
        raw.exceptions(std::ios::badbit | std::ios::failbit);
        answers.exceptions(std::ios::badbit | std::ios::failbit);
        summary << std::setprecision(17)
                << "pass,phase,round,queries,threads,elapsed_us,elapsed_s_float,qps_float,mean_ms,p50_ms,p95_ms,p99_ms,process_read_bytes,cpu_seconds\n";
        raw << "pass,query,ms\n" << std::setprecision(17);
        answers << "pass,query,rank,id,distance_bits\n";
        for (int pass = 0; pass < 4; ++pass)
        {
            const auto reads = ProcessReads();
            rusage before{}, after{};
            getrusage(RUSAGE_SELF, &before);
            auto batch = HistoricalBatch<std::uint8_t>(index, queryset, 5, 16, 200);
            getrusage(RUSAGE_SELF, &after);
            const auto bytes = ProcessReads() - reads;
            float mean = 0;
            for (int q = 0; q < 200; ++q)
            {
                if (!std::isfinite(batch.latencies[q]) || batch.latencies[q] < 0)
                    throw std::runtime_error("Invalid latency");
                mean += batch.latencies[q];
                raw << pass << "," << q << "," << batch.latencies[q] << "\n";
                for (int rank = 0; rank < 5; ++rank)
                {
                    const auto *result = batch.results[q].GetResult(rank);
                    if (!result || result->VID < 0 || !std::isfinite(result->Dist))
                        throw std::runtime_error("Invalid search result");
                    uint32_t bits;
                    memcpy(&bits, &result->Dist, sizeof(bits));
                    answers << pass << "," << q << "," << rank << "," << result->VID << "," << bits << "\n";
                }
            }
            auto latencies = batch.latencies;
            std::sort(latencies.begin(), latencies.end());
            const auto seconds = [](const timeval &time) { return time.tv_sec + time.tv_usec * 1e-6; };
            const auto cpu = seconds(after.ru_utime) + seconds(after.ru_stime) -
                             seconds(before.ru_utime) - seconds(before.ru_stime);
            summary << pass << "," << (pass % 2 ? "measured" : "primer") << "," << pass / 2 + 1
                    << ",200,16," << batch.elapsedUs << "," << batch.elapsedSeconds << "," << batch.qps << ","
                    << mean / 200 << "," << latencies[100] << "," << latencies[190] << "," << latencies[198]
                    << "," << bytes << "," << cpu << "\n";
            summary.flush();
            std::cout << "pass=" << pass << " qps=" << batch.qps << " device_read_bytes=" << bytes << "\n";
        }
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << "\n";
        return 1;
    }
}
