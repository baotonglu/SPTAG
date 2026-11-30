// Read-only diagnosis, NOT a manager recovery or certified benchmark result.
// Reuses only the explicitly selected diagnostic import to isolate query-client changes.
#ifndef TIKV_PROBE_SOURCE
#define TIKV_PROBE_SOURCE "AnnService/src/Core/SPANN/TiKVPostingBackend.cpp"
#endif
#define OpenTiKVPostingBackend OpenTiKVPostingBackendForRetainedProbe
#include TIKV_PROBE_SOURCE
#undef OpenTiKVPostingBackend

#include <cstdlib>
#include <fstream>
#include <iterator>

namespace SPTAG::SPANN
{
namespace
{
class RetainedReadOnlyBackend : public ManagedTiKVBackend
{
  public:
    RetainedReadOnlyBackend(std::shared_ptr<ManagedRawClient> client, const std::string &prefix)
        : ManagedTiKVBackend(client, prefix, 1), m_readClient(std::move(client)), m_readPrefix(prefix + Number(1))
    {
    }

    std::shared_ptr<Helper::KeyValueIO> View(const std::string &tenant, uint64_t index) override
    {
        return std::make_shared<ManagedTiKVView>(m_readClient,
                                                 m_readPrefix + "v" + Number(tenant.size()) + tenant + Number(index));
    }

  private:
    std::shared_ptr<ManagedRawClient> m_readClient;
    std::string m_readPrefix;
};
} // namespace

ErrorCode OpenReadOnlyRetainedTiKVForProbe(const PostingBackendOptions &options, const std::string &, uint64_t,
                                           const std::string &, std::shared_ptr<PostingBackend> &owner)
{
    const char *path = std::getenv("SPTAG_RETAINED_PROBE_IDENTITY");
    if (!path)
        return ErrorCode::Fail;
    std::ifstream input(path, std::ios::binary);
    std::string identity((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    if (identity.size() != 32)
        return ErrorCode::Fail;
    auto client = std::make_shared<ManagedRawClient>(options.tikvPDAddresses);
    auto result = client->Open();
    if (result != ErrorCode::Success)
        return result;
    const std::string format("\0SPTAG-managed-posting-v1\0", 26);
    owner = std::make_shared<RetainedReadOnlyBackend>(client, options.tikvKeyPrefix + format + Number(identity.size()) +
                                                                  identity);
    return ErrorCode::Success;
}
} // namespace SPTAG::SPANN

#define OpenTiKVPostingBackend OpenReadOnlyRetainedTiKVForProbe
#include "../../Test/posting_backend_perf.cpp"
#undef OpenTiKVPostingBackend
