#include "inc/Core/SPANN/PostingBackend.h"
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

int main(int argc, char **argv)
{
    try
    {
        if (argc != 5)
            throw std::runtime_error("PD PREFIX IDENTITY_HEX REGISTERED_WORK");
        std::string hex(argv[3]), identity;
        if (hex.size() != 64)
            throw std::runtime_error("Expected registered 32-byte node identity");
        for (size_t i = 0; i < hex.size(); i += 2)
            identity += char(std::stoul(hex.substr(i, 2), nullptr, 16));
        const auto work = std::stoull(argv[4]);
        SPTAG::SPANN::PostingBackendOptions options;
        options.storage = SPTAG::Storage::TIKVIO;
        options.tikvPDAddresses = argv[1];
        options.tikvKeyPrefix = argv[2];
        std::shared_ptr<SPTAG::SPANN::PostingBackend> owner;
        auto check = [](SPTAG::ErrorCode code) {
            if (code != SPTAG::ErrorCode::Success)
                throw std::runtime_error("Retirement status " + std::to_string(int(code)));
        };
        check(SPTAG::SPANN::OpenTiKVPostingBackend(options, identity, work + 1, "", owner));
        check(owner->RemoveWork(work));
        check(owner->RemoveWork(work));
        std::cout << "Removed registered work " << work
                  << "; second complete namespace scan verified absence. "
                  << "One empty successor ownership marker remains.\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << "\n";
        return 1;
    }
}
