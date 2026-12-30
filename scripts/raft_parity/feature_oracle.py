"""Run pinned C++ feature write policy and range code over a volatile ordered-map adapter."""

import hashlib
import json
import random
import subprocess
import sys
import tempfile
from pathlib import Path


def source(root, path, sha):
    data = (root / path).read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError(path)
    return data.decode()


def build(root, d, filter_driver=None):
    model = source(
        root,
        "model/feature_model.h",
        "ddfafb033137f917e96f34387f8e2950c87bd274e76a44f3839d964387a7e8d6",
    )
    impl = source(
        root,
        "extension/feature/implement.cc",
        "8ffe77236caec36cc563448159e92236459ebd907d2853ccaed4ca44df036632",
    )
    schema = source(
        root,
        "extension/feature/interface.proto",
        "1f48c0f03b4a0457e99e71079243ad491ffd2dfdd13c7154992e8ded303bb795",
    )
    flags = source(
        root,
        "extension/feature/flags.cc",
        "a923fe95ab2b1ea9feb628ae47a5560c67cfa47d6a652f3025b431cffe59c2fe",
    )
    if "feature_max_size, 5000UL" not in flags:
        raise ValueError("retention")
    (d / "interface.proto").write_text(schema)
    subprocess.run(["protoc", "--cpp_out=.", "interface.proto"], cwd=d, check=True)
    model = model[model.index("class FeatureOrSet") : model.index("using FeatureModel")]
    policy = impl[
        impl.index("    Point feature_item;", impl.index("Status Add(")) : impl.index(
            "REGISTER_FUNCTION(FEATURE, ADD"
        )
    ]
    adapter = r"""
#include "interface.pb.h"
#include <map>
#include <functional>
#include <iostream>
#include <string>
using namespace bcache2::feature2;
namespace partition { struct CmdContext {}; }
struct Property {};
struct Status {
    static Status OK(){return {};}
    static Status NotFound(const std::string&){throw 1;}
    static Status InvalidArgument(const std::string&){throw 2;}
};
template<class K,class V> struct PersistentMap {
    std::map<K,V> m;
    struct Iterator {
        typename std::map<K,V>::iterator it;
        bool operator!=(const Iterator& o)const{return it!=o.it;}
        bool operator==(const Iterator& o)const{return it==o.it;}
        void operator++(){++it;}
        K First()const{return it->first;}
        V Second()const{return it->second;}
        Property GetProperty()const{return {};}
    };
    Iterator Find(K k){return {m.find(k)};}
    Iterator End(){return {m.end()};}
    Iterator LowerBound(K k){return {m.lower_bound(k)};}
    void Put(partition::CmdContext*,K k,V v){m[k]=v;}
    void DelBegin(partition::CmdContext*){m.erase(m.begin());}
    uint64_t Size(){return m.size();}
};
"""
    main = r"""
struct Object {
    PersistentMap<uint64_t,std::string> data;
    FeatureOrSet series{&data};
    FeatureOrSet& OrSet(){return series;}
};
constexpr uint64_t FLAGS_feature_max_size=5000;
Status apply(Object* object,const AddRequest& request){
"""
    main += (
        policy
        + r"""
int main(){
    int writes,queries;
    while(std::cin>>writes>>queries){
        Object object;
        for(int w=0;w<writes;w++){
            int p,n;std::cin>>p>>n;
            AddRequest req;req.set_policy(static_cast<WritePolicy>(p));
            while(n--){
                uint64_t ts;std::string val;std::cin>>ts>>val;
                auto pt=req.add_point_list();pt->set_ts(ts);pt->set_value(val);
            }
            apply(&object,req);
        }
        for(int j=0;j<queries;j++){
            uint64_t lo,hi,count;std::cin>>lo>>hi>>count;
            object.series.Query(lo,hi,count,[](uint64_t t,std::string v){
                std::cout<<t<<':'<<v<<' ';
            });
            std::cout<<'\n';
        }
    }
}
"""
    )
    if filter_driver is not None:
        main = main[:main.index("int main()")] + filter_driver.replace(
            "// FILTER_IMPL", impl[impl.index("void ParseFilter("):impl.index("Status Add(")]
        )
    (d / "oracle.cc").write_text(adapter + model + main)
    subprocess.run(
        [
            "g++",
            "-O1",
            "-std=c++17",
            "oracle.cc",
            "interface.pb.cc",
            "-lprotobuf",
            "-o",
            "oracle",
        ],
        cwd=d,
        check=True,
    )


def generate(root, n):
    rng = random.Random(20261228)
    cases = []
    lines = []
    for i in range(n):
        start = 1000 + i * 20
        writes = []
        for p in (0, 2, 3):
            points = [
                (start + rng.randrange(10), str(rng.randrange(100000)))
                for _ in range(9)
            ]
            writes.append((p, points))
        queries = [
            (start, start + 10, 20),
            (start, start + 5, 20),
            (start + 2, start + 3, 5),
            (start + 1, start + 9, 3),
            (start + 4, start + 10, 1),
            (start + 6, start + 9, 8),
        ]
        cases.append(dict(key="cpp-features-" + str(i), writes=writes, queries=queries))
        lines.append(f"{len(writes)} {len(queries)}")
        for p, points in writes:
            lines.append(
                f"{p} {len(points)} " + " ".join(f"{t} {v}" for t, v in points)
            )
        lines.extend(f"{lo} {hi} {limit}" for lo, hi, limit in queries)
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        build(root, d)
        out = subprocess.run(
            [d / "oracle"],
            input="\n".join(lines) + "\n",
            text=True,
            stdout=subprocess.PIPE,
            check=True,
        )
    rows = iter(out.stdout.splitlines())
    for case in cases:
        case["expected"] = [
            [(int(t), v) for t, v in (s.split(":") for s in next(rows).split())]
            for _ in case["queries"]
        ]
        print(json.dumps(case, separators=(",", ":")))
    if next(rows, None) is not None:
        raise ValueError("extra C++ rows")


if __name__ == "__main__":
    generate(Path(sys.argv[1]), int(sys.argv[2]))
