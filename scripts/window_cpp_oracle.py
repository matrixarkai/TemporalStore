"""Build a deterministic fixture from the archived C++ reducer functions."""
from pathlib import Path
import argparse, re, subprocess, zipfile, hashlib
if not __debug__:
    raise RuntimeError("oracle verification requires assertions")
parser = argparse.ArgumentParser()
parser.add_argument("archive", type=Path)
parser.add_argument("--sets", type=int, default=1)
args = parser.parse_args()
if not 1 <= args.sets <= 1024:
    parser.error("--sets must be between 1 and 1024")
archive = args.archive
assert hashlib.sha256(archive.read_bytes()).hexdigest()=='51255f1c39a9980b8e6a2620dcebc9373c67d02225d8016cd83c90dfe9fb5150'
with zipfile.ZipFile(archive) as z:
    root='TemporalStore-cpp-main/src/extension/temporal_aggregate/'
    source=z.read(root+'implement.cc').decode()
    proto=z.read(root+'interface.proto').decode()
def function(name):
    return re.search(r'^(?:Status|uint64_t) '+name+r'\(.*?^}', source, re.M|re.S)[0]
enum=re.search(r'enum AggregateOp \{.*?\}',proto,re.S)[0].replace(';',',')
delta=re.search(r'const int64_t delta = .*?;',source)[0]
code="""#include <algorithm>
#include <climits>
#include <cstdint>
#include <iostream>
#include <map>
#include <random>
struct Status {
 bool success;
 static Status OutOfRange(const char*) { return {false}; }
 static Status InvalidArgument(const char*) { return {false}; }
 static Status OK(){return {true};}
};
"""+enum+';\n'+'\n'.join(map(function,['BucketId','MergeValue','FoldQueryValue']))+"""
struct Request {
 AggregateOp kind;
 int64_t v;
 AggregateOp op()const{return kind;}
 int64_t value()const{return v;}
};
int main(){
 std::mt19937_64 rng(20261228);
 for(int i=0;i<""" + str(4096 * args.sets) + """;++i){
  Request request{AggregateOp(i%4),0};
  std::map<uint64_t,int64_t> buckets;
  std::cout<<i%4;
  for(uint64_t stamp:{200,100,199,300}){
   request.v=stamp==100?0:int64_t(rng()%20001)-10000;
   """+delta+"""
   auto id=BucketId(stamp,100);
   bool exists=buckets.count(id);
   auto& old=buckets[id];
   if(!MergeValue(request.kind,exists,old,delta,&old).success)return 2;
   std::cout<<" "<<request.v<<" "<<old;
  }
  for(uint64_t end:{200,300,400,301}){
   int64_t answer=0; bool has=false;
   for(auto [id,v]:buckets)
    if(id>=BucketId(150,100)&&id<=BucketId(end-1,100))
     if(!FoldQueryValue(request.kind,v,&has,&answer).success)return 3;
   if(!has)return 4;
   std::cout<<" "<<answer;
  }
  std::cout<<std::endl;
 }
}
"""
Path('oracle.cc').write_text(code)
subprocess.run(['g++','-std=c++17','-O2','oracle.cc','-o','oracle'],check=True)
with open('oracle.tsv','wb') as output:
    subprocess.run(['./oracle'],stdout=output,check=True)
def verify(idx,line):
    row=list(map(int,line.split()))
    op=row[0]
    assert len(row)==13 and op==idx%4
    a,b,c,d=[1 if op==0 and x==0 else x for x in row[1:9:2]]
    f=[sum,sum,min,max][op]
    assert row[2:9:2]==[a,b,f([b,c]),d]
    assert row[9:]==[f([b,c]),f([a,b,c]),f([a,b,c,d]),f([a,b,c,d])]
with Path("oracle.tsv").open("rb") as src:
    for batch in range(args.sets):
        lines = []
        for idx in range(4096):
            line = src.readline()
            verify(idx, line)
            lines.append(line)
        if args.sets > 1:
            with Path(f"oracle-{batch:03d}.tsv").open("xb") as dest:
                dest.writelines(lines)
    assert not src.read(1)
print(f"{args.sets * 4096} C++ cases verified, {args.sets * 16384} merge results and {args.sets * 16384} query results")
