"""Build a deterministic fixture from the archived C++ reducer functions."""
from pathlib import Path
import argparse, re, subprocess, zipfile, hashlib
if not __debug__:
    raise RuntimeError("oracle verification requires assertions")
parser = argparse.ArgumentParser()
parser.add_argument("archive", type=Path)
parser.add_argument("--sets", type=int, default=1)
parser.add_argument("--varied", action="store_true",
                    help="Append width, four stamps, four starts, four exclusive ends and a presence bitmask")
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
 constexpr bool varied = """ + ("true" if args.varied else "false") + """;
 std::mt19937_64 rng(varied ? 20261230 : 20261228);
 const uint64_t widths[] = {2, 3, 17, 100, 1000, 60000, 3600000, 86400000};
 for(int i=0;i<""" + str(4096 * args.sets) + """;++i){
  Request request{AggregateOp(i%4),0};
  std::map<uint64_t,int64_t> buckets;
  std::cout<<i%4;
  const uint64_t w = varied ? widths[(i/4)%8] : 100;
  const uint64_t base = !varied ? 100 : ((i/32)%2 ? (1700000000000ULL/w + rng()%1000)*w : 0);
  uint64_t stamps[] = {base+w,base,base+w-1,base+2*w};
  uint64_t starts[] = {base+w/2,base+w/2,base+w/2,base+w/2};
  uint64_t ends[] = {base+w,base+2*w,base+3*w,base+2*w+1};
  if(varied){
   std::rotate(stamps,stamps+(i/64)%4,stamps+4);
   // A one-millisecond overlap, an exact boundary, and a disjoint range.
   starts[1]=base+w-1;
   starts[2]=base+w;
   ends[2]=base+2*w+1;
   starts[3]=base+3*w;
   ends[3]=base+4*w;
  }
  int step=0;
  for(uint64_t stamp:stamps){
   request.v=step++==1?0:int64_t(rng()%20001)-10000;
   """+delta+"""
   auto id=BucketId(stamp,w);
   bool exists=buckets.count(id);
   auto& old=buckets[id];
   if(!MergeValue(request.kind,exists,old,delta,&old).success)return 2;
   std::cout<<" "<<request.v<<" "<<old;
  }
  unsigned present=0;
  for(int q=0;q<4;++q){
   int64_t answer=0; bool has=false;
   for(auto [id,v]:buckets)
    if(id>=BucketId(starts[q],w)&&id<=BucketId(ends[q]-1,w))
     if(!FoldQueryValue(request.kind,v,&has,&answer).success)return 3;
   if(has)present|=1U<<q;
   std::cout<<" "<<(has?answer:0);
  }
  if(varied){
   std::cout<<" "<<w;
   for(auto t:stamps)std::cout<<" "<<t;
   for(auto t:starts)std::cout<<" "<<t;
   for(auto t:ends)std::cout<<" "<<t;
   std::cout<<" "<<present;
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
    assert len(row)==(27 if args.varied else 13) and op==idx%4
    width, *times = row[13:18] if args.varied else [100, 200, 100, 199, 300]
    starts = row[18:22] if args.varied else [150]*4
    ends = row[22:26] if args.varied else [200, 300, 400, 301]
    assert width > 0 and len(set(times)) == 4
    fold = [sum, sum, min, max][op]
    buckets = {}
    for stamp, raw, expected in zip(times, row[1:9:2], row[2:9:2]):
        bucket = stamp // width
        delta = 1 if op == 0 and raw == 0 else raw
        buckets.setdefault(bucket, []).append(delta)
        assert fold(buckets[bucket]) == expected
    mask = 0
    for q, (start, end) in enumerate(zip(starts, ends)):
        assert 0 <= start < end
        values = [v for b, group in buckets.items()
                  if b*width < end and (b+1)*width > start for v in group]
        if values:
            mask |= 1 << q
        assert row[9+q] == (fold(values) if values else 0)
    assert mask == (row[26] if args.varied else 15)
    assert mask == (7 if args.varied else 15)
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
