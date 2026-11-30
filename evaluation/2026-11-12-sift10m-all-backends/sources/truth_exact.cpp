// Exhaustive UInt8/128 squared-L2 truth; no ANN or approximate candidate selection.
#include <algorithm>
#include <array>
#include <cstdint>
#include <fstream>
#include <immintrin.h>
#include <iostream>
#include <stdexcept>
#include <vector>
#include <omp.h>

std::vector<uint8_t> Read(const char* path, int& count)
{
    std::ifstream input(path, std::ios::binary);
    int dimension = 0;
    input.read(reinterpret_cast<char*>(&count), 4);
    input.read(reinterpret_cast<char*>(&dimension), 4);
    if (!input || count <= 0 || dimension != 128) throw std::runtime_error("Invalid vector header");
    std::vector<uint8_t> result(size_t(count) * 128);
    input.read(reinterpret_cast<char*>(result.data()), result.size());
    if (!input || input.peek() != EOF) throw std::runtime_error("Invalid vector length");
    return result;
}

int main(int argc, char** argv)
{
    try {
        if (argc != 7) throw std::runtime_error("BASE QUERIES TENANT COUNT IDS_OUT DISTANCES_OUT");
        int n, nq;
        auto base = Read(argv[1], n);
        auto queries = Read(argv[2], nq);
        const int tenant = std::stoi(argv[3]), tenants = std::stoi(argv[4]);
        if (tenants <= 0 || tenant < 0 || tenant >= tenants || n < 5)
            throw std::runtime_error("Invalid tenant shape");
        const int assigned = (nq - 1 - tenant) / tenants + 1;
        std::vector<int32_t> ids(size_t(assigned) * 5), distances(size_t(assigned) * 5);
        #pragma omp parallel for schedule(dynamic, 1)
        for (int ordinal = 0; ordinal < assigned; ++ordinal) {
            const int q = tenant + ordinal * tenants;
            __m256i query[8];
            for (int block = 0; block < 8; ++block)
                query[block] = _mm256_cvtepu8_epi16(_mm_loadu_si128(
                    reinterpret_cast<const __m128i*>(queries.data() + size_t(q) * 128 + block * 16)));
            std::array<std::pair<int32_t, int32_t>, 5> best;
            best.fill({INT32_MAX, INT32_MAX});
            for (int id = 0; id < n; ++id) {
                __m256i total = _mm256_setzero_si256();
                for (int block = 0; block < 8; ++block) {
                    auto value = _mm256_cvtepu8_epi16(_mm_loadu_si128(
                        reinterpret_cast<const __m128i*>(base.data() + size_t(id) * 128 + block * 16)));
                    auto difference = _mm256_sub_epi16(query[block], value);
                    total = _mm256_add_epi32(total, _mm256_madd_epi16(difference, difference));
                }
                auto sum = _mm_add_epi32(_mm256_castsi256_si128(total), _mm256_extracti128_si256(total, 1));
                sum = _mm_hadd_epi32(sum, sum);
                sum = _mm_hadd_epi32(sum, sum);
                auto item = std::make_pair(_mm_cvtsi128_si32(sum), id);
                if (item < best[4]) {
                    best[4] = item;
                    for (int k = 4; k > 0 && best[k] < best[k-1]; --k) std::swap(best[k], best[k-1]);
                }
            }
            for (int k = 0; k < 5; ++k) {
                ids[size_t(ordinal) * 5 + k] = best[k].second;
                distances[size_t(ordinal) * 5 + k] = best[k].first;
            }
        }
        for (auto item : {std::make_pair(argv[5], &ids), std::make_pair(argv[6], &distances)}) {
            std::ofstream output(item.first, std::ios::binary);
            output.write(reinterpret_cast<const char*>(item.second->data()), item.second->size() * 4);
            if (!output) throw std::runtime_error("Truth output failed");
        }
        std::cout << "Exact AVX2 integer truth: " << assigned << " queries x " << n
                  << " vectors, OpenMP threads=" << omp_get_max_threads() << "\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << "\n";
        return 1;
    }
}
