#pragma once
#include "inc/Core/Common/WorkSpace.h"
#include <cstdlib>
#include <array>
#include <mutex>
#include <vector>

namespace Diagnostic
{
template <typename T>
class RotatingFactory : public SPTAG::COMMON::IWorkSpaceFactory<T>
{
    std::mutex mutex;
    std::vector<std::unique_ptr<T>> slots;
    size_t cursor = 0, activeSlot = 0;
    bool active = false;
public:
    explicit RotatingFactory(size_t count) : slots(count)
    {
        if (count < 1 || count > 16)
            std::abort();
    }
    std::unique_ptr<T> GetWorkSpace() override
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (active)
            std::abort();
        active = true;
        activeSlot = cursor++ % slots.size();
        return std::move(slots[activeSlot]);
    }
    void ReturnWorkSpace(std::unique_ptr<T> value) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (!active)
            std::abort();
        slots[activeSlot] = std::move(value);
        active = false;
    }
};

inline bool Rotate(const char *kind)
{
    const char *selected = std::getenv("DIAG_ROTATE_KIND");
    return selected && (std::string(selected) == kind || std::string(selected) == "both");
}
inline size_t RotationCount()
{
    return std::stoul(std::getenv("DIAG_ROTATE_COUNT"));
}
inline bool ShareTable(const char *kind)
{
    const char *selected = std::getenv("DIAG_SHARE_TABLE");
    return selected && (std::string(selected) == kind || std::string(selected) == "both");
}
inline SPTAG::COMMON::OptHashPosVector &Table(bool head, int maxCheck, int exponent)
{
    static std::mutex mutex;
    static std::array<std::unique_ptr<SPTAG::COMMON::OptHashPosVector>, 2> tables;
    std::lock_guard<std::mutex> lock(mutex);
    auto &table = tables[head ? 1 : 0];
    if (!table)
    {
        table = std::make_unique<SPTAG::COMMON::OptHashPosVector>();
        table->Init(maxCheck, exponent);
    }
    return *table;
}
}
