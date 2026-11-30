#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <openssl/sha.h>
#include <rocksdb/db.h>
#include <rocksdb/merge_operator.h>
#include <rocksdb/metadata.h>
#include <rocksdb/table_properties.h>
#include <rocksdb/utilities/options_util.h>

class Append : public rocksdb::AssociativeMergeOperator
{
    std::string name;

  public:
    explicit Append(std::string value) : name(std::move(value))
    {
    }
    const char *Name() const override
    {
        return name.c_str();
    }
    bool Merge(const rocksdb::Slice &, const rocksdb::Slice *old, const rocksdb::Slice &operand, std::string *out,
               rocksdb::Logger *) const override
    {
        *out = old ? old->ToString() : std::string{};
        out->append(operand.data(), operand.size());
        return true;
    }
};

void Check(const rocksdb::Status &s)
{
    if (!s.ok())
        throw std::runtime_error(s.ToString());
}

void Describe(rocksdb::DB *db, rocksdb::ColumnFamilyHandle *cf, const std::string &stage)
{
    rocksdb::ColumnFamilyMetaData metadata;
    db->GetColumnFamilyMetaData(cf, &metadata);
    uint64_t entries = 0, merges = 0, raw = 0, blocks = 0, data = 0;
    rocksdb::TablePropertiesCollection properties;
    Check(db->GetPropertiesOfAllTables(cf, &properties));
    for (const auto &[path, p] : properties)
    {
        entries += p->num_entries;
        merges += p->num_merge_operands;
        raw += p->raw_value_size;
        blocks += p->num_data_blocks;
        data += p->data_size;
    }
    std::cout << "tables," << stage << "," << cf->GetName() << "," << metadata.file_count << ","
              << metadata.blob_file_count << "," << metadata.blob_file_size << "," << entries << "," << merges << ","
              << raw << "," << blocks << "," << data << "\n";
    for (const auto &level : metadata.levels)
        std::cout << "level," << stage << "," << cf->GetName() << "," << level.level << "," << level.files.size() << ","
                  << level.size << "\n";
}

void Digest(rocksdb::DB *db, rocksdb::ColumnFamilyHandle *cf, const std::string &stage)
{
    SHA256_CTX hash;
    SHA256_Init(&hash);
    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(rocksdb::ReadOptions(), cf));
    uint64_t count = 0, bytes = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        const auto key = it->key(), value = it->value();
        const uint64_t lengths[] = {key.size(), value.size()};
        SHA256_Update(&hash, lengths, sizeof(lengths));
        SHA256_Update(&hash, key.data(), key.size());
        SHA256_Update(&hash, value.data(), value.size());
        ++count;
        bytes += value.size();
    }
    Check(it->status());
    unsigned char result[SHA256_DIGEST_LENGTH];
    SHA256_Final(result, &hash);
    std::cout << "digest," << stage << "," << count << "," << bytes << ",";
    for (auto byte : result)
        std::cout << std::hex << std::setw(2) << std::setfill('0') << unsigned(byte);
    std::cout << std::dec << "\n";
}

int main(int argc, char **argv)
{
    if (argc != 3)
        return 2;
    const std::filesystem::path path = std::filesystem::canonical(argv[2]);
    const std::string owned = "/datadisk/sptag-backends-bdc176fc/rocksdb-diagnosis-20261113/";
    if (path.string().rfind(owned, 0) != 0)
        throw std::runtime_error("Not an owned diagnosis DB");
    const bool compact = std::string(argv[1]).rfind("compact", 0) == 0;
    rocksdb::ConfigOptions config;
    config.ignore_unknown_options = true;
    rocksdb::DBOptions options;
    std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
    Check(rocksdb::LoadLatestOptions(config, path, &options, &descriptors));
    for (auto &cf : descriptors)
    {
        if (cf.name == "postings" || descriptors.size() == 1)
            cf.options.merge_operator = std::make_shared<Append>(
                cf.name == "postings" ? "SPTAG.NamespacedPostingAppend.v1" : "AnnMergeOperator");
        cf.options.disable_auto_compactions = true;
        if (cf.name == "postings" && std::string(argv[1]) == "compact-inline")
            cf.options.enable_blob_files = false;
    }
    rocksdb::DB *raw = nullptr;
    std::vector<rocksdb::ColumnFamilyHandle *> handles;
    Check(compact ? rocksdb::DB::Open(options, path, descriptors, &handles, &raw)
                  : rocksdb::DB::OpenForReadOnly(options, path, descriptors, &handles, &raw));
    std::unique_ptr<rocksdb::DB> db(raw);
    for (auto *cf : handles)
    {
        Describe(db.get(), cf, "before");
        if (compact && cf->GetName() == "postings")
        {
            Digest(db.get(), cf, "before");
            rocksdb::CompactRangeOptions range;
            range.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
            Check(db->CompactRange(range, cf, nullptr, nullptr));
            Digest(db.get(), cf, "after");
            Describe(db.get(), cf, "after");
        }
    }
    for (auto *cf : handles)
        delete cf;
}
