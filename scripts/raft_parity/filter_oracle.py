"""Exercise pinned C++ filter parsing, filtering and count with generated FeaturePoint."""
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from feature_oracle import build

DRIVER = r"""
#include <unordered_map>
#include <iomanip>
struct Schema { FeaturePoint Of(){return {};} };
struct ExecuteEnv { template<class T> T* GetModuleCustomConfig(){static T t;return &t;} };
struct InstanceReader {
    FeaturePoint pt;
    InstanceReader(FeaturePoint p):pt(p){}
    std::shared_ptr<InstanceReader> Decode(const std::string& bytes){return pt.ParseFromString(bytes)?std::make_shared<InstanceReader>(*this):nullptr;}
    FeaturePoint* Instance(){return &pt;}
    uint64_t GetUInt64(const std::string& k){
        return pt.GetReflection()->GetUInt64(pt,pt.GetDescriptor()->FindFieldByName(k));
    }
    uint32_t GetUInt32(const std::string& k){
        return pt.GetReflection()->GetUInt32(pt,pt.GetDescriptor()->FindFieldByName(k));
    }
};
// FILTER_IMPL
int main(){
    ExecuteEnv env;
    uint64_t seed;
    int queries;
    while(std::cin>>seed>>queries){
        Object obj;
        AddRequest req; req.set_policy(UPSERT);
        for(int i=0;i<16;i++){
            FeaturePoint row;
            row.set_gid((1ULL<<54)+seed+i);
            row.set_duration((seed+i)%10);
            row.set_action_type(i%4);
            row.set_author_id((1ULL<<63)+i);
            auto p=req.add_point_list();
            p->set_ts(100+i);
            p->set_value(row.SerializeAsString());
            for(unsigned char c:p->value()) std::cout<<std::hex<<std::setw(2)<<std::setfill('0')<<int(c);
            std::cout<<std::dec<<' ';
        }
        std::cout<<'\n';
        apply(&obj,req);
        while(queries--){
            int lo,hi,limit,n;
            std::cin>>lo>>hi>>limit>>n;
            QueryRequest q;
            while(n--){
                std::string k,op,v;std::cin>>k>>op>>v;
                q.add_filters(k+" "+op+" "+v);
            }
            std::map<std::string,std::function<bool(uint64_t)>> filters;
            ParseFilter(&q,&filters);
            obj.series.Query(lo,hi,limit,[&](uint64_t t,std::string v){
                if(Filter(&env,v,filters)) std::cout<<t<<' ';
            });
            std::cout<<'\n';
        }
    }
}
"""

OPS = {'=': 'equal', '!=': 'not_equal', '>': 'greater_than', '<': 'less_than'}


def generate(root, count):
    lines = []
    cases = []
    for seed in range(count):
        queries = [
            (100, 115, 16, []),
            (100, 116, 5, [('action_type', '=', 2)]),
            (102, 116, 12, [('duration', '>', 4), ('action_type', '!=', 1)]),
            (100, 116, 16, [('duration', '>', 6), ('duration', '<', 3)]),
            (100, 116, 16, [('duration', '<', 3), ('duration', '>', 6)]),
            (100, 116, 16, [('author_id', '>', 2**63 + 10)]),
            (100, 116, 16, [('gid', '=', 2**54 + seed + 12)]),
            (104, 108, 12, [('action_type', '=', 0)]),
        ]
        lines.append(f'{seed} {len(queries)}')
        for lo, hi, limit, predicates in queries:
            lines.append(f'{lo} {hi} {limit} {len(predicates)}')
            lines.extend(f'{k} {op} {v}' for k, op, v in predicates)
        cases.append(dict(key=f'filtered-{seed}', queries=queries))
    with tempfile.TemporaryDirectory() as name:
        d = Path(name)
        build(root, d, DRIVER)
        output = subprocess.check_output([d / 'oracle'], input='\n'.join(lines) + '\n', text=True)
    rows = iter(output.splitlines())
    for case in cases:
        case['points'] = next(rows).split()
        assert len(case['points']) == 16
        case['expected'] = [list(map(int, next(rows).split())) for _ in case['queries']]
        print(json.dumps(case))
    assert next(rows, None) is None


if __name__ == '__main__':
    generate(Path(sys.argv[1]), int(sys.argv[2]))
