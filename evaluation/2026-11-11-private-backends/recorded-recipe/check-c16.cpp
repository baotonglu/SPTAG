#define main RecordedMain
#include "/home/baotonglu/SPTAG/evaluation/2026-11-10-tenant-serving/recorded-recipe/tenant_perf-serving.cpp"
#undef main
#include <barrier>

int main(int argc, char **argv)
{
    try
    {
        if (argc != 5 || std::filesystem::exists(argv[4]))
            throw std::runtime_error("check MODE ROOT QUERIES NEW_OUTPUT");
        Engine engine;
        engine.Open(argv[1], argv[2], 1);
        Vectors queries(argv[3]);
        std::ifstream input(std::getenv("TENANT_PERF_TRACE"), std::ios::binary);
        input.exceptions(std::ios::badbit | std::ios::failbit);
        int32_t count, length;
        input.read(reinterpret_cast<char *>(&count), 4);
        input.read(reinterpret_cast<char *>(&length), 4);
        if (count != 16 || length != 10000)
            throw std::runtime_error("Unexpected query trace");
        std::vector<std::vector<int32_t>> trace(count, std::vector<int32_t>(length));
        for (auto &row : trace)
            input.read(reinterpret_cast<char *>(row.data()), row.size() * sizeof(int32_t));
        struct Row
        {
            std::array<BasicResult, 5> results;
            int status;
        };
        std::vector<std::vector<Row>> rows(count, std::vector<Row>(500));
        std::barrier sync(count);
        std::atomic<int> errors{0};
        std::vector<std::thread> workers;
        const auto warmupEnd = Clock::now() + std::chrono::seconds(5);
        for (int worker = 0; worker < count; ++worker)
            workers.emplace_back([&, worker] {
                std::vector<BasicResult> results;
                sync.arrive_and_wait();
                int offset = 0;
                while (Clock::now() < warmupEnd)
                {
                    if (engine.Search("tenant-000", queries.Row(trace[worker][offset++ % length]), results) !=
                        ErrorCode::Success)
                        ++errors;
                }
                sync.arrive_and_wait();
                for (int request = 0; request < 500; ++request)
                {
                    auto &row = rows[worker][request];
                    auto status = engine.Search("tenant-000", queries.Row(trace[worker][request]), results);
                    row.status = int(status);
                    if (status != ErrorCode::Success || results.size() != 5)
                        ++errors;
                    else
                        std::copy(results.begin(), results.end(), row.results.begin());
                    for (const auto &result : row.results)
                        if (result.VID < 0)
                            ++errors;
                }
            });
        for (auto &worker : workers)
            worker.join();
        std::ofstream out(argv[4]);
        out.exceptions(std::ios::badbit | std::ios::failbit);
        out << "thread,request,query,status,rank,id,distance_bits\n";
        for (int worker = 0; worker < count; ++worker)
            for (int request = 0; request < 500; ++request)
                for (int rank = 0; rank < 5; ++rank)
                {
                    const auto &row = rows[worker][request];
                    uint32_t bits;
                    memcpy(&bits, &row.results[rank].Dist, sizeof(bits));
                    out << worker << "," << request << "," << trace[worker][request] << "," << row.status << ","
                        << rank << "," << row.results[rank].VID << "," << bits << "\n";
                }
        std::cout << "validated_queries,8000,errors," << errors.load() << "\n";
        return errors ? 1 : 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << "\n";
        return 1;
    }
}
