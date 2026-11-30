#define HOT70_BATCH_MAIN
#include "diagnose-batch.cpp"

int main(int argc, char **argv)
{
    if (argc != 4)
        return 2;
    for (int repeat = 0; repeat < 2; ++repeat) {
        std::vector<std::pair<std::string, std::string>> cases = {
            {"1", "uniform"}, {"1", "hot"}, {"16", "uniform"}, {"16", "hot"}};
        if (repeat)
            std::reverse(cases.begin(), cases.end());
        for (const auto &[threads, mix] : cases) {
            std::string output = std::string(argv[2]) + "-c" + threads + "-" + mix + "-" +
                argv[3] + "-" + std::to_string(repeat) + ".csv";
            std::vector<std::string> values = {"diagnose", argv[1], output, threads, mix, "1500", "0", "0"};
            std::vector<char *> args;
            for (auto &value : values)
                args.push_back(value.data());
            const auto code = DiagnosticTrialMain(args.size(), args.data());
            if (code)
                return code;
            std::cout << "TRIAL " << output << std::endl;
        }
    }
}
