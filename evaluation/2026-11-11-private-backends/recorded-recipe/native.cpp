#define main RecordedMain
#include "/home/baotonglu/SPTAG/evaluation/2026-11-10-tenant-serving/recorded-recipe/tenant_perf-serving.cpp"
#undef main
#include "inc/Core/SPANN/ExtraRocksDBController.h"
#include "inc/Core/SPANN/ExtraFileController.h"

class ImportMerge : public rocksdb::AssociativeMergeOperator
{
public:
    bool Merge(const rocksdb::Slice &, const rocksdb::Slice *existing, const rocksdb::Slice &operand,
               std::string *result, rocksdb::Logger *) const override
    {
        *result = existing ? existing->ToString() : std::string{};
        result->append(operand.data(), operand.size());
        return true;
    }
    const char *Name() const override { return "AnnMergeOperator"; }
};

class ImportSource
{
    std::unique_ptr<rocksdb::DB> db;
    std::unique_ptr<rocksdb::Iterator> iterator;

    ErrorCode Read(SizeType &key, std::string *value)
    {
        if (!iterator->Valid())
        {
            if (!iterator->status().ok())
                throw std::runtime_error(iterator->status().ToString());
            return ErrorCode::Fail;
        }
        if (iterator->key().size() != sizeof(key))
            throw std::runtime_error("Invalid native RocksDB key");
        memcpy(&key, iterator->key().data(), sizeof(key));
        *value = iterator->value().ToString();
        return ErrorCode::Success;
    }
public:
    explicit ImportSource(const std::string &path)
    {
        rocksdb::Options options;
        options.merge_operator = std::make_shared<ImportMerge>();
        rocksdb::DB *raw = nullptr;
        const auto status = rocksdb::DB::OpenForReadOnly(options, path, &raw);
        if (!status.ok())
            throw std::runtime_error(status.ToString());
        db.reset(raw);
    }
    ErrorCode StartToScan(SizeType &key, std::string *value)
    {
        iterator.reset(db->NewIterator(rocksdb::ReadOptions()));
        iterator->SeekToFirst();
        return Read(key, value);
    }
    ErrorCode NextToScan(SizeType &key, std::string *value)
    {
        iterator->Next();
        return Read(key, value);
    }
};

uint64_t PostingHash(const std::string &value)
{
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : value)
        hash = (hash ^ byte) * 1099511628211ULL;
    return hash;
}

void Convert(const std::string &source, const std::string &destination, const std::string &manifest)
{
    namespace fs = std::filesystem;
    if (fs::exists(destination) || fs::exists(manifest))
        throw std::runtime_error("Conversion requires new outputs");
    Helper::IniReader config;
    Check(config.LoadIniFile(source + "/indexloader.ini"));
    SPANN::Options options;
    for (const char *section : {"Base", "SelectHead", "BuildHead", "BuildSSDIndex"})
        for (const auto &[key, value] : config.GetParameters(section))
            Check(options.SetParameter(section, key.c_str(), value.c_str()));
    if (!options.m_shareDB || options.m_recovery || options.m_storage != Storage::ROCKSDBIO ||
        options.m_enableDataCompression || options.m_asyncMergeInSearch ||
        options.m_checksumCheck || options.m_checksumInRead || options.m_cacheSize != 0)
        throw std::runtime_error("Unexpected source layout");
    fs::create_directories(destination);
    for (const auto &entry : fs::directory_iterator(source))
        if (entry.is_regular_file() || entry.path().filename() == options.m_headIndexFolder)
            fs::copy(entry.path(), fs::path(destination) / entry.path().filename(), fs::copy_options::recursive);

    ImportSource rocks(source + "/" + options.m_KVFile + "_0");
    options.m_indexDirectory = destination;
    options.m_storage = Storage::FILEIO;
    const auto prefix = destination + "/" + options.m_ssdMappingFile + "_0";
    std::ofstream data(prefix + "_postings", std::ios::binary);
    std::ofstream mapping(prefix, std::ios::binary);
    data.exceptions(std::ios::badbit | std::ios::failbit);
    mapping.exceptions(std::ios::badbit | std::ios::failbit);
    const int limit = std::max(options.m_postingPageLimit, options.m_searchPostingPageLimit) +
                      options.m_bufferLength + 1;
    auto write = [](std::ostream &stream, const auto &number) {
        stream.write(reinterpret_cast<const char *>(&number), sizeof(number));
    };
    SizeType headerCount = 0, columns = limit + 1;
    write(mapping, headerCount);
    write(mapping, columns);
    std::ofstream out(manifest);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << "key,bytes,fnv64\n";
    SizeType key;
    std::string value;
    auto status = rocks.StartToScan(key, &value);
    uint64_t count = 0, bytes = 0;
    int64_t used = 0;
    const std::string zeros(PageSize, '\0');
    while (status == ErrorCode::Success)
    {
        const auto blocks = (value.size() + PageSize - 1) >> PageSizeEx;
        if (blocks >= size_t(limit))
            throw std::runtime_error("Posting exceeds native FILEIO block limit");
        std::vector<int64_t> addresses(limit, -1);
        addresses[0] = value.size();
        for (size_t block = 0; block < blocks; ++block)
            addresses[block + 1] = used++;
        const int64_t storedKey = key;
        write(mapping, storedKey);
        mapping.write(reinterpret_cast<const char *>(addresses.data()), limit * sizeof(int64_t));
        data.write(value.data(), value.size());
        data.write(zeros.data(), blocks * PageSize - value.size());
        out << key << "," << value.size() << "," << PostingHash(value) << "\n";
        ++count;
        bytes += value.size();
        status = rocks.NextToScan(key, &value);
    }
    if (!count)
        throw std::runtime_error("Empty source posting database");
    headerCount = count;
    mapping.seekp(0);
    write(mapping, headerCount);
    mapping.close();
    data.close();
    out.close();
    int64_t total = int64_t(options.m_startFileSize) << (30 - PageSizeEx);
    const int64_t growth = int64_t(options.m_growthFileSize) << (30 - PageSizeEx);
    while (double(total - used) / total < options.m_growThreshold)
        total += growth;
    fs::resize_file(prefix + "_postings", uint64_t(total) * PageSize);
    {
        std::ofstream pool(prefix + "_postings_blockpool", std::ios::binary);
        pool.exceptions(std::ios::badbit | std::ios::failbit);
        const int64_t free = total - used;
        write(pool, free);
        write(pool, total);
        for (int64_t address = used; address < total; ++address)
            write(pool, address);
    }
    // Validate the packed format through the unmodified native FILEIO MultiGet.
    SPANN::FileIO file(options, 0);
    if (!file.Available())
        throw std::runtime_error("Cannot reopen destination FILEIO");
    SPANN::ExtraWorkSpace workspace;
    workspace.Initialize(options.m_maxCheck, options.m_hashExp,
                         std::max(options.m_searchInternalResultNum, options.m_reassignK),
                         (limit - 1) << PageSizeEx, true, false);
    for (auto &request : workspace.m_diskRequests)
        request.m_status = 0;
    status = rocks.StartToScan(key, &value);
    uint64_t verified = 0;
    while (status == ErrorCode::Success)
    {
        std::vector<SizeType> keys;
        std::vector<std::string> expected;
        while (status == ErrorCode::Success && keys.size() < 64)
        {
            keys.push_back(key);
            expected.push_back(value);
            status = rocks.NextToScan(key, &value);
        }
        Check(file.MultiGet(keys, workspace.m_pageBuffers, MaxTimeout, &workspace.m_diskRequests));
        for (size_t i = 0; i < keys.size(); ++i)
        {
            auto &buffer = workspace.m_pageBuffers[i];
            if (buffer.GetAvailableSize() != expected[i].size() ||
                memcmp(buffer.GetBuffer(), expected[i].data(), expected[i].size()))
                throw std::runtime_error("Native FILEIO posting readback mismatch");
            ++verified;
        }
    }
    if (verified != count)
        throw std::runtime_error("Incomplete native FILEIO verification");
    std::cout << "verified_postings," << count << "," << bytes << "\n";
}

int main(int argc, char **argv)
{
    if (argc != 5 || std::string(argv[1]) != "convert-fileio")
        return RecordedMain(argc, argv);
    try
    {
        Convert(argv[2], argv[3], argv[4]);
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "Conversion failed: " << error.what() << "\n";
        return 1;
    }
}
