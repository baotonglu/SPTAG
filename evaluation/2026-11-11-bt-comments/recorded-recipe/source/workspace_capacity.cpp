#include "inc/Core/Common/WorkSpace.h"
#include <iostream>
#include <random>

struct Scratch {};

int main()
{
    using Factory = SPTAG::COMMON::InstanceThreadLocalWorkSpaceFactory<Scratch>;
    std::cout << "active_instances,warmup_lookups,measured_lookups,workspace_creations\n";
    for (int count : {32, 128})
    {
        std::vector<std::unique_ptr<Factory>> factories;
        for (int i = 0; i < count; ++i)
            factories.push_back(std::make_unique<Factory>());
        std::mt19937 rng(20261111);
        std::uniform_int_distribution<int> select(0, count - 1);
        int creations = 0;
        for (int request = 0; request < 15000; ++request)
        {
            auto &factory = factories[select(rng)];
            auto workspace = factory->GetWorkSpace();
            if (!workspace)
            {
                if (request >= 5000)
                    ++creations;
                workspace = std::make_unique<Scratch>();
            }
            factory->ReturnWorkSpace(std::move(workspace));
        }
        std::cout << count << ",5000,10000," << creations << "\n";
        if ((count == 32 && creations != 0) || (count == 128 && creations == 0))
            return 1;
    }
}
