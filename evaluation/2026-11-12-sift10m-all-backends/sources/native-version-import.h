void VersionsTiKV(const std::string& root, const std::string& pd,
                  const std::string& prefix, const std::string& manifest, bool write)
{
    SPANN::TiKVIO db(pd, prefix, false, 0);
    if (!db.Available()) throw std::runtime_error("TiKV version-map import unavailable");
    std::vector<std::map<SizeType, uint8_t>> layers(2);
    SizeType globalCount = 0;
    for (int layer = 0; layer < 2; ++layer)
    {
        std::ifstream in(root + "/DeletedIDs.bin_" + std::to_string(layer), std::ios::binary);
        in.exceptions(std::ios::badbit | std::ios::failbit);
        SizeType count;
        in.read(reinterpret_cast<char*>(&count), sizeof(count));
        if (count < 1) throw std::runtime_error("Empty frozen local version map");
        for (SizeType i = 0; i < count; ++i)
        {
            SizeType vid;
            uint8_t version;
            in.read(reinterpret_cast<char*>(&vid), sizeof(vid));
            in.read(reinterpret_cast<char*>(&version), 1);
            if (vid < 0 || !layers[layer].emplace(vid, version).second)
                throw std::runtime_error("Invalid/duplicate frozen VID");
            globalCount = std::max(globalCount, vid + 1);
        }
    }
    std::ofstream out(manifest);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << "layer,vid,version\n";
    for (int layer = 0; layer < 2; ++layer)
    {
        const auto countKey = "vc:" + std::to_string(layer);
        std::string countValue(reinterpret_cast<const char*>(&globalCount), sizeof(globalCount));
        if (write) Check(db.Put(countKey, countValue, MaxTimeout, nullptr));
        std::string countActual;
        Check(db.Get(countKey, &countActual, MaxTimeout, nullptr));
        if (countActual != countValue) throw std::runtime_error("TiKV count readback mismatch");
        for (SizeType first = 0; first < globalCount; first += 512)
        {
            std::vector<std::string> keys, values;
            std::vector<uint8_t> expected;
            for (SizeType vid = first; vid < std::min(globalCount, first + 512); ++vid)
            {
                std::ostringstream key;
                key << "v:" << layer << ':' << std::setw(10) << std::setfill('0') << vid;
                keys.push_back(key.str());
                auto found = layers[layer].find(vid);
                const auto version = found == layers[layer].end() ? uint8_t(0xfe) : found->second;
                values.emplace_back(1, char(version));
                expected.push_back(version);
                out << layer << "," << vid << "," << int(version) << "\n";
            }
            if (write) Check(db.MultiPut(keys, values, MaxTimeout, nullptr));
            std::vector<std::string> actual;
            Check(db.MultiGet(keys, &actual, MaxTimeout, nullptr));
            if (actual != values) throw std::runtime_error("TiKV version/deletion-map readback mismatch");
        }
    }
    std::cout << "verified_dense_version_entries," << uint64_t(globalCount)*2
              << ",global_id_ceiling," << globalCount << std::endl;
}
