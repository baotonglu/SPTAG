#include "inc/Core/SPANN/ExtraRocksDBController.h"
#include <fstream>
#include <iostream>
#include <stdexcept>

int main(int argc, char **argv)
{
    try {
        if (argc != 4)
            throw std::runtime_error("native-rocksdb-verify DB EXPECTED_MANIFEST OUTPUT_MANIFEST");
        std::ifstream expected(argv[2]);
        expected.exceptions(std::ios::badbit);
        std::ofstream output(argv[3]);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        std::string line;
        if (!std::getline(expected, line) || line != "key,bytes,fnv64")
            throw std::runtime_error("Invalid expected posting manifest");
        output << line << "\n";
        SPTAG::SPANN::RocksDBIO db(argv[1], false);
        if (!db.Available())
            throw std::runtime_error("Native RocksDB unavailable");
        uint64_t count = 0, bytes = 0;
        while (std::getline(expected, line)) {
            const auto first = line.find(','), second = line.find(',', first + 1);
            if (first == std::string::npos || second == std::string::npos)
                throw std::runtime_error("Invalid manifest row");
            const auto key = std::stoull(line.substr(0, first));
            const auto size = std::stoull(line.substr(first + 1, second - first - 1));
            const auto hash = std::stoull(line.substr(second + 1));
            if (key > SPTAG::MaxSize)
                throw std::runtime_error("Posting key exceeds native signed capacity");
            std::string value;
            if (db.Get(SPTAG::SizeType(key), &value, std::chrono::microseconds::max(), nullptr)
                    != SPTAG::ErrorCode::Success)
                throw std::runtime_error("Native RocksDB Get failed");
            uint64_t actual = 14695981039346656037ULL;
            for (unsigned char byte : value)
                actual = (actual ^ byte) * 1099511628211ULL;
            if (size != value.size() || hash != actual)
                throw std::runtime_error("Native RocksDB readback mismatch");
            output << line << "\n";
            ++count;
            bytes += value.size();
        }
        if (!count || !expected.eof())
            throw std::runtime_error("Empty or incomplete manifest");
        std::cout << "verified_postings," << count << "," << bytes << "\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << "FATAL: " << error.what() << "\n";
        return 1;
    }
}
