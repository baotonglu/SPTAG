template <typename T>
Batch HistoricalBatch(std::shared_ptr<VectorIndex> &index, std::shared_ptr<VectorSet> &queryset,
                      int searchK, int numThreads, int numQueries)
{
    // Benchmark: Query performance with detailed latency stats
    std::vector<float> latencies(numQueries);
    std::atomic_size_t queriesSent(0);
    std::vector<QueryResult> results(numQueries);
    std::vector<SPANN::SearchStats> searchStats(numQueries);
    auto* spannIndex = dynamic_cast<SPANN::Index<T>*>(index.get());

    for (int i = 0; i < numQueries; i++)
    {
        results[i] = QueryResult((const T *)queryset->GetVector(i), searchK, false);
    }

    std::vector<std::thread> threads;
    threads.reserve(numThreads);

    auto batchStart = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < numThreads; i++)
    {
        threads.emplace_back([&]() {
            size_t qid;
            while ((qid = queriesSent.fetch_add(1)) < numQueries)
            {
                auto t1 = std::chrono::high_resolution_clock::now();
                if (spannIndex != nullptr)
                {
                    spannIndex->SearchIndex(results[qid], &searchStats[qid]);
                }
                else
                {
                    index->SearchIndex(results[qid]);
                }
                auto t2 = std::chrono::high_resolution_clock::now();
                latencies[qid] = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count() / 1000.0f;
            }
        });
    }

    for (auto &thread : threads)
        thread.join();

    auto batchEnd = std::chrono::high_resolution_clock::now();
    float batchLatency =
        std::chrono::duration_cast<std::chrono::microseconds>(batchEnd - batchStart).count() / 1000000.0f;


    auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(batchEnd - batchStart).count();
    return {std::move(latencies), std::move(results), std::move(searchStats), elapsedUs,
            batchLatency, numQueries / batchLatency};
}
