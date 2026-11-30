import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess

ROOT = Path(__file__).parent
FILES = ROOT.parent
REPO = Path("/home/baotonglu/SPTAG")
OLD = FILES / "sift1m-matched-20261110"
BASE = OLD / "baseline-source"
os.sched_setaffinity(0, range(16))
os.nice(10)

historical = subprocess.check_output(
    ["git", "-C", str(REPO), "show", "bf0f98522d12dd47365b06e0d8fa415ae185e5f3:Test/src/SPFreshTest.cpp"],
    text=True)
(ROOT / "historical-SPFreshTest.cpp").write_text(historical)
start = historical.index("    // Benchmark: Query performance with detailed latency stats",
                         historical.index("void BenchmarkQueryPerformance("))
end = historical.index("    // Optional: dump", start)
body = historical[start:end]
assert body.count("spannIndex->SearchIndex(results[qid], &searchStats[qid]);") == 1
function = """template <typename T>
Batch HistoricalBatch(std::shared_ptr<VectorIndex> &index, std::shared_ptr<VectorSet> &queryset,
                      int searchK, int numThreads, int numQueries)
{
""" + body + """
    auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(batchEnd - batchStart).count();
    return {std::move(latencies), std::move(results), std::move(searchStats), elapsedUs,
            batchLatency, numQueries / batchLatency};
}
"""
(ROOT / "historical-timing.h").write_text(function)
command = subprocess.check_output(
    ["ninja", "-C", str(OLD / "baseline-build"), "-t", "commands",
     "AnnService/CMakeFiles/SPTAGLibStatic.dir/src/Core/SPANN/SPANNIndex.cpp.o"], text=True).strip()
flags = shlex.split(command)
for flag in ("-MD",):
    flags.remove(flag)
for flag in ("-MT", "-MF", "-o"):
    index = flags.index(flag)
    del flags[index:index + 2]
flags[1:1] = ["-I" + str(ROOT / "overlay")]
flags[flags.index(str(BASE / "AnnService/src/Core/SPANN/SPANNIndex.cpp"))] = str(ROOT / "SPANNIndex.cpp")
flags += ["-o", str(ROOT / "SPANNIndex.cpp.o")]
(ROOT / "compile-object-command.json").write_text(json.dumps(flags, indent=2) + "\n")
with (ROOT / "compile-object.log").open("w") as log:
    subprocess.run(flags, check=True, stdout=log, stderr=subprocess.STDOUT)
archive = ROOT / "libSPTAGLibStatic.a"
shutil.copy2(BASE / "Release/libSPTAGLibStatic.a", archive)
subprocess.run(["ar", "r", str(archive), str(ROOT / "SPANNIndex.cpp.o")], check=True)
link = ["g++", "-std=c++20", "-O3", "-DNDEBUG", "-fopenmp", "-fno-omit-frame-pointer",
        "-DTBB", "-DROCKSDB", "-DNUMA", "-I", str(ROOT / "overlay"), "-I", str(BASE / "AnnService"),
        str(ROOT / "bench.cpp"), "-o", str(ROOT / "bench"), str(archive),
        str(BASE / "Release/libDistanceUtils.a"), "-lrocksdb", "-lzstd", "-lboost_system",
        "-lboost_thread", "-lboost_serialization", "-lboost_wserialization", "-lboost_regex",
        "-lboost_filesystem", "-ltbb", "-lnuma", "-ldl", "-pthread", "-lrt", "-lm"]
(ROOT / "compile-harness-command.json").write_text(json.dumps(link, indent=2) + "\n")
with (ROOT / "compile-harness.log").open("w") as log:
    subprocess.run(link, check=True, stdout=log, stderr=subprocess.STDOUT)
print("Built one native binary for all three settings; historical timed body copied unchanged", flush=True)
