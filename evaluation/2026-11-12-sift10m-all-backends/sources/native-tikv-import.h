void VerifyRocks(const std::string& source, const std::string&, const std::string& manifest)
{
    ImportSource scan(source);
    SPANN::RocksDBIO db(source.c_str(), false);
    if (!db.Available()) throw std::runtime_error("Native RocksDB unavailable");
    std::ofstream out(manifest);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << "key,bytes,fnv64\n";
    SizeType key;
    std::string expected, actual;
    uint64_t count = 0, bytes = 0;
    auto status = scan.StartToScan(key, &expected);
    while (status == ErrorCode::Success)
    {
        Check(db.Get(key, &actual, MaxTimeout, nullptr));
        if (actual != expected) throw std::runtime_error("Native RocksDB readback mismatch");
        out << key << "," << expected.size() << "," << PostingHash(expected) << "\n";
        ++count; bytes += expected.size();
        status = scan.NextToScan(key, &expected);
    }
    if (!count) throw std::runtime_error("Empty source");
    std::cout << "verified_postings," << count << "," << bytes << std::endl;
}

void ImportTiKV(const std::string& source, const std::string& pd,
                const std::string& prefix, const std::string& manifest, bool write = true)
{
    ImportSource scan(source);
    SPANN::TiKVIO db(pd, prefix, false, 0);
    if (!db.Available()) throw std::runtime_error("Native TiKV unavailable");
    std::ofstream out(manifest);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << "key,bytes,fnv64\n";
    SizeType key;
    std::string value;
    uint64_t count = 0, bytes = 0;
    auto status = scan.StartToScan(key, &value);
    while (status == ErrorCode::Success)
    {
        std::vector<std::string> keys, values;
        std::vector<SizeType> numeric;
        while (status == ErrorCode::Success && keys.size() < 64)
        {
            numeric.push_back(key);
            keys.emplace_back(reinterpret_cast<const char*>(&key), sizeof(key));
            values.push_back(value);
            out << key << "," << value.size() << "," << PostingHash(value) << "\n";
            ++count; bytes += value.size();
            status = scan.NextToScan(key, &value);
        }
        if (write) Check(db.MultiPut(keys, values, MaxTimeout, nullptr));
        std::vector<std::string> actual(keys.size());
        Check(db.MultiGet(numeric, &actual, MaxTimeout, nullptr));
        if (actual != values) throw std::runtime_error("Native TiKV readback mismatch");
    }
    if (!count) throw std::runtime_error("Empty import");
    std::cout << "verified_postings," << count << "," << bytes << std::endl;
}
