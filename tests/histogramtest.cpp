// Histogram test: ImarisWriter's adaptive histogram (float32, uint32) as changed in third_party/imariswriter
// (README.md there), against upstream's own bpHistogram.cxx, which is compiled into this test too.
//
// 1. Values for which upstream's AddValue returns: nothing may change. Each case feeds the same values to three
//    builders: upstream's AddValue, the changed AddValue, and its block call AddValues in calls of many lengths.
//    After every call the whole states are compared: bin counts, bin limits (every bit), smallest and largest
//    value, total; and at the end the histogram a file gets.
//
//   values : integers, scaled integers, signed noise, outliers, narrow ranges far from zero, constant, two values,
//            bin limits, +0 and -0, denormals, huge values, the largest floats, NaN (first, few, many, all),
//            infinities, values that move the bins left and right in the middle of a call, uint32 (above 2^24 too),
//            a builder that was merged into.
//   calls  : everything at once, fixed lengths from 1 to 4097, random lengths.
//   run    : the block loop itself takes all values inside the bins and stops at the first four with one outside.
//
// 2. Values for which upstream's AddValue never returns: +inf after finite values, -inf first or after a constant,
//    a constant and then a value above about 1e19 (these on x86-64 only: elsewhere the processor's float-to-integer
//    cast makes upstream return, and they are cases of 1), two huge values, and neighbouring floats just below a
//    power of two (0.99999994 and 1); and merges of such builders. The changed builder must close its bins at
//    exactly that value (upstream returned for all before it, which is checked), and from there on count every
//    value, keep finite limits around all finite values, and give the infinities to the first and last bin.
//
// Upstream's builder never gets a value at which the changed one closed its bins, so this test cannot hang on it.
//
// Built twice on x86-64: as it is (SSE2) and with -U__SSE2__, the plain loop other processors use.
//   usage: histogramTest    Exit 0 = pass, 1 = fail.
#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif
#include "interface/bpConverterTypes.h"   // before the two namespaces: both files include it (upstream's, not changed)
#define private public   // the builder's state (every standard header bpHistogram.cxx includes is included above)
namespace upstream {
#include "writer/bpHistogram.cxx"          // upstream's, from its source folder
}
#undef __BP_HISTOGRAM__                    // bpHistogram.h's include guard
#include "bpHistogram.cxx"                 // the changed one
#undef private

typedef bpHistogramBuilderAdaptive Builder;
typedef upstream::bpHistogramBuilderAdaptive Upstream;
static int gFail=0, gCompared=0;

static bool sameBits(float a,float b){ return std::memcmp(&a,&b,sizeof(a))==0; }
static bool sameValue(float a,float b){ return a==b || (a!=a && b!=b); }   // +0 == -0: no result depends on a zero's sign
// What differs in the second builder, which got the same values as the first (closed bins do not use mValueMin and mValueMax).
template<class A,class B> static std::string difference(const A& first,const B& second){
    const auto& a=*first.mImpl; const auto& b=*second.mImpl; char s[200];
    if(a.mCountTotal!=b.mCountTotal){ std::snprintf(s,sizeof(s),"total %llu, not %llu",(unsigned long long)b.mCountTotal,(unsigned long long)a.mCountTotal); return s; }
    if(!sameBits(a.mBinValueMin,b.mBinValueMin) || !sameBits(a.mBinValueMax,b.mBinValueMax)){
        std::snprintf(s,sizeof(s),"bins from %.9g to %.9g, not %.9g to %.9g",b.mBinValueMin,b.mBinValueMax,a.mBinValueMin,a.mBinValueMax); return s; }
    if(!second.mImpl->mIsClosed && (!sameValue(a.mValueMin,b.mValueMin) || !sameValue(a.mValueMax,b.mValueMax))){
        std::snprintf(s,sizeof(s),"values from %.9g to %.9g, not %.9g to %.9g",b.mValueMin,b.mValueMax,a.mValueMin,a.mValueMax); return s; }
    for(size_t i=0;i<a.mBinCounts.size();i++) if(a.mBinCounts[i]!=b.mBinCounts[i]){
        std::snprintf(s,sizeof(s),"bin %zu holds %llu, not %llu",i,(unsigned long long)b.mBinCounts[i],(unsigned long long)a.mBinCounts[i]); return s; }
    return "";
}

static std::string closedDifference(const Builder& one,const Builder& block){
    const auto &a=*one.mImpl, &b=*block.mImpl;
    return a.mIsClosed!=b.mIsClosed ? "closed bins in one only" : a.mCountBelow!=b.mCountBelow || a.mCountAbove!=b.mCountAbove ? "other counts beyond the bins" : "";
}
// The histogram a file gets: its limits (every bit: a file has them as text, "-nan" too) and bins.
static std::string histogramDifference(const Upstream& up,const Builder& b){
    const auto x=up.GetHistogram(); const auto y=b.GetHistogram();
    if(!sameBits(x.GetMin(),y.GetMin()) || !sameBits(x.GetMax(),y.GetMax()) || x.GetNumberOfBins()!=y.GetNumberOfBins()) return "GetHistogram: other limits or number of bins";
    for(size_t i=0;i<x.GetNumberOfBins();i++) if(x.GetCount(i)!=y.GetCount(i)) return "GetHistogram: other counts";
    return "";
}
static bool failed(const std::string& name,const std::string& what){ gFail++; std::printf("  FAIL %s: %s\n",name.c_str(),what.c_str()); return false; }

// ---- 1. upstream's AddValue returns ----

struct Nothing { template<class B> void operator()(B&) const {} };

// v to the three builders in calls whose lengths next() gives; start prepares each builder first
template<typename T,class Start>
static bool feed(const std::string& name,const std::vector<T>& v,const std::function<size_t()>& next,const Start& start){
    Upstream up; Builder one, block; start(one); start(block);
    if(one.mImpl->mIsClosed) return failed(name,"the bins are closed at the start");
    start(up);
    for(size_t i=0;i<v.size();){
        const size_t n=std::min(next(),v.size()-i);
        for(size_t k=0;k<n;k++){
            const bpFloat x=static_cast<bpFloat>(v[i+k]); one.AddValue(x);
            if(one.mImpl->mIsClosed) return failed(name,"value "+std::to_string(i+k)+" closed the bins");   // and does not go to upstream's
            up.AddValue(x);
        }
        block.AddValues(v.data()+i,n);
        std::string d=difference(up,one); if(!d.empty()) d="AddValue: "+d;
        if(d.empty()){ d=difference(one,block); if(d.empty()) d=closedDifference(one,block); if(!d.empty()) d="AddValues: "+d; }
        gCompared++;
        if(!d.empty()) return failed(name,"after values "+std::to_string(i)+" to "+std::to_string(i+n)+": "+d);
        i+=n;
    }
    const std::string d=histogramDifference(up,block);
    return d.empty() || failed(name,d);
}
template<typename T,class Start=Nothing>
static void check(const std::string& name,const std::vector<T>& v,const Start& start=Start()){
    bool ok=feed(name+", one call",v,[&]{ return v.size(); },start);
    for(size_t n:{1,2,3,4,5,7,63,64,65,66,67,68,256,1000,4095,4096,4097})
        ok=feed(name+", calls of "+std::to_string(n),v,[&]{ return n; },start) && ok;
    std::mt19937 g(7);
    for(int r=0;r<4;r++) ok=feed(name+", calls of random length",v,[&]{ return size_t(1)+g()%(r%2?300:9000); },start) && ok;
    std::printf("%-44s %7zu values: %s\n",name.c_str(),v.size(),ok?"equal":"DIFFERENT");
}

// ---- 2. upstream's AddValue does not return ----

static const float kMaxLimit=1e33f;   // closed bins count values beyond it apart

// Every value counted, finite limits around the finite values lo to hi, and the infinities in the file's end bins.
static bool closedStateOk(const std::string& name,const Builder& b,uint64_t total,float lo,float hi,uint64_t below,uint64_t above){
    const auto& s=*b.mImpl; const auto h=b.GetHistogram(); char t[260];
    uint64_t bins=s.mCountBelow+s.mCountAbove, file=0; for(auto c:s.mBinCounts) bins+=c;
    for(size_t i=0;i<h.GetNumberOfBins();i++) file+=h.GetCount(i);
    if(!s.mIsClosed) return failed(name,"the bins are not closed");
    if(s.mCountTotal!=total || bins!=total || file!=total){
        std::snprintf(t,sizeof(t),"%llu values, %llu in the bins, %llu in the histogram, not %llu",(unsigned long long)s.mCountTotal,(unsigned long long)bins,(unsigned long long)file,(unsigned long long)total); return failed(name,t); }
    if(!(std::fabs(s.mBinValueMin)<=kMaxLimit) || !(std::fabs(s.mBinValueMax)<=kMaxLimit) || !std::isfinite(h.GetMin()) || !std::isfinite(h.GetMax()) || !(h.GetMin()<=h.GetMax())){
        std::snprintf(t,sizeof(t),"bins from %g to %g, histogram from %g to %g",s.mBinValueMin,s.mBinValueMax,h.GetMin(),h.GetMax()); return failed(name,t); }
    if(lo<=hi && (lo<s.mBinValueMin || hi>s.mBinValueMax)){
        std::snprintf(t,sizeof(t),"values from %.9g to %.9g, bins from %.9g to %.9g",lo,hi,s.mBinValueMin,s.mBinValueMax); return failed(name,t); }
    if(s.mCountBelow!=below || s.mCountAbove!=above || h.GetCount(0)<below || h.GetCount(h.GetNumberOfBins()-1)<above){
        std::snprintf(t,sizeof(t),"%llu below and %llu above the bins, not %llu and %llu",(unsigned long long)s.mCountBelow,(unsigned long long)s.mCountAbove,(unsigned long long)below,(unsigned long long)above); return failed(name,t); }
    return true;
}

// The state of a builder, to see what the value that closes it does.
struct State { std::vector<bpUInt64> bins; float lo, hi; uint64_t total;
    explicit State(const Builder& b): bins(b.mImpl->mBinCounts), lo(b.mImpl->mBinValueMin), hi(b.mImpl->mBinValueMax), total(b.mImpl->mCountTotal) {} };
// b, which x closed, is what its bins before x give when they are closed and then get x: no count moved or lost.
static bool closedFrom(const std::string& name,const State& before,float x,const Builder& b){
    Builder want; auto& w=*want.mImpl; w.mBinCounts=before.bins; w.mBinValueMin=before.lo; w.mBinValueMax=before.hi; w.mCountTotal=before.total;
    w.Close();
    if(std::fabs(before.lo)<=kMaxLimit && std::fabs(before.hi)<=kMaxLimit && w.mBinCounts!=before.bins) return failed(name,"closing the bins changed their counts");
    w.AddValueClosed(x,1);
    std::string d=difference(want,b); if(d.empty()) d=closedDifference(want,b);
    return d.empty() || failed(name,"at the closing value: "+d);
}
// The counts of closed bins against the values themselves, of which the first `open` came before the bins were closed (and
// may be in any bin): up to the end of each bin as many values as there are below it, give or take those within two bins;
// and the bins are not much wider than the values.
static bool countsOk(const std::string& name,const Builder& b,const std::vector<float>& v,size_t open){
    const auto& s=*b.mImpl; std::vector<float> in; char t[200];
    for(float x:v) if(std::fabs(x)<=kMaxLimit) in.push_back(x);
    if(in.empty() || !(s.mBinValueMin<s.mBinValueMax)) return true;
    std::sort(in.begin(),in.end());
    const double lo=s.mBinValueMin, width=(double(s.mBinValueMax)-lo)/double(s.mBinCounts.size()); uint64_t counted=0;
    if(in.back()>in.front() && double(s.mBinValueMax)-lo>8*(double(in.back())-in.front())){
        std::snprintf(t,sizeof(t),"bins from %g to %g for values from %g to %g",s.mBinValueMin,s.mBinValueMax,in.front(),in.back()); return failed(name,t); }
    for(size_t i=0;i<s.mBinCounts.size();i++){
        counted+=s.mBinCounts[i]; const double end=lo+width*double(i+1);
        const uint64_t least=std::lower_bound(in.begin(),in.end(),end-2*width,[](float x,double e){ return x<e; })-in.begin();
        const uint64_t most=std::upper_bound(in.begin(),in.end(),end+2*width,[](double e,float x){ return e<x; })-in.begin();
        if(counted+open<least || counted>most+open){
            std::snprintf(t,sizeof(t),"%llu values up to bin %zu, not %llu to %llu",(unsigned long long)counted,i,(unsigned long long)least,(unsigned long long)most); return failed(name,t); }
    }
    return true;
}

// Upstream's AddValue returns for the values before v[at] and never for v[at] (x86Only: on other processors it
// returns for all of them). The values before v[at] are finite, or v[at] is the second value.
static void closes(const std::string& name,const std::vector<float>& v,size_t at,bool x86Only=true){
#if defined(__aarch64__)
    if(x86Only){ check(name+" (upstream returns here)",v); return; }
#endif
    (void)x86Only;
    Upstream up; Builder one; bool ok=true; uint64_t below=0, above=0;
    float lo=std::numeric_limits<float>::infinity(), hi=-lo;
    auto count=[&](float x){ if(x>kMaxLimit) above++; else if(!(x>=-kMaxLimit)) below++; else { lo=std::min(lo,x); hi=std::max(hi,x); } };
    for(size_t i=0;i<v.size() && ok;i++){
        const State before(one);
        one.AddValue(v[i]); count(v[i]);
        if(one.mImpl->mIsClosed!=(i>=at)){ ok=failed(name,"value "+std::to_string(i)+(i<at?" closed the bins":" did not close the bins")); break; }
        if(i<at){ up.AddValue(v[i]); const std::string d=difference(up,one); if(!d.empty()) ok=failed(name,"after value "+std::to_string(i)+": "+d); }
        else if(i<at+50 || i%997==0 || i+1==v.size()) ok=closedStateOk(name+", after value "+std::to_string(i),one,i+1,lo,hi,below,above);
        if(ok && i==at) ok=closedFrom(name,before,v[i],one);
        gCompared++;
    }
    if(ok && at<=5) ok=countsOk(name,one,v,at);
    std::mt19937 g(7);
    for(int r=0;r<8 && ok;r++){
        Builder block;
        for(size_t i=0;i<v.size();){ const size_t n=std::min<size_t>(r==0?v.size():r==1?1:1+g()%(r%2?300:9000),v.size()-i); block.AddValues(v.data()+i,n); i+=n; }
        std::string d=difference(one,block); if(d.empty()) d=closedDifference(one,block);
        if(!d.empty()) ok=failed(name,"AddValues: "+d);
        gCompared++;
    }
    const auto h=one.GetHistogram();
    std::printf("%-44s %7zu values: %s, histogram from %.9g to %.9g\n",name.c_str(),v.size(),ok?"closed":"WRONG",h.GetMin(),h.GetMax());
}

// Upstream returns for all of a and for all of b, and for their builders merged into an empty one (as the converter
// merges), but not for b's merged into a's (x86Only: as above).
static void mergeCloses(const std::string& name,const std::vector<float>& a,const std::vector<float>& b,bool x86Only=true){
    Upstream ua, ub, uboth; Builder pa, pb, both; bool ok=true, returns=false;
#if defined(__aarch64__)
    returns=x86Only;
#endif
    (void)x86Only;
    // adds or merges x into the changed builder p, then into upstream's u unless that closed p's bins
    auto add=[&](Builder& p,Upstream& u,float x){ p.AddValue(x); if(p.mImpl->mIsClosed) ok=false; else u.AddValue(x); };
    auto merge=[&](Builder& p,Upstream& u,const Builder& q,const Upstream& v){ p.Merge(q); if(p.mImpl->mIsClosed) ok=false; else u.Merge(v); };
    for(size_t i=0;i<a.size() && ok;i++) add(pa,ua,a[i]);
    for(size_t i=0;i<b.size() && ok;i++) add(pb,ub,b[i]);
    if(ok) merge(both,uboth,pa,ua);
    if(ok) merge(both,uboth,pb,ub);
    if(!ok) failed(name,"closed where upstream returns");
    else{ std::string d=difference(uboth,both); if(d.empty()) d=histogramDifference(uboth,both); if(!d.empty()) ok=failed(name,"into an empty builder: "+d); }
    gCompared++;
    if(ok && returns){
        merge(pa,ua,pb,ub); const std::string d=ok?difference(ua,pa):"closed where upstream returns";
        if(!d.empty()) ok=failed(name,d);
    }
    else if(ok){
        const float lo=std::min(*std::min_element(a.begin(),a.end()),*std::min_element(b.begin(),b.end()));
        const float hi=std::max(*std::max_element(a.begin(),a.end()),*std::max_element(b.begin(),b.end()));
        pa.Merge(pb);
        ok=closedStateOk(name,pa,a.size()+b.size(),lo,hi,0,0);
        // (a merge adds each bin's values at its middle)
        const auto& m=*pa.mImpl; const float mlo=m.GetValue(m.GetBinId(lo)), mhi=m.GetValue(m.GetBinId(hi));
        Builder again; again.Merge(pa); again.Merge(pb); again.Merge(pa);   // a closed builder merged, and merged into
        ok=ok && closedStateOk(name+", merged again",again,2*a.size()+3*b.size(),mlo,mhi,0,0);
    }
    gCompared++;
    std::printf("%-44s %7zu values: %s\n",name.c_str(),a.size()+b.size(),!ok?"WRONG":returns?"equal":"closed");
}

#if !defined(__aarch64__)   // (there upstream returns for the infinities)
// A closed builder that counts values beyond its bins, merged into an empty one, into an ordinary one and with one.
static void closedMerges(const std::vector<float>& ordinary,const std::vector<float>& v,uint64_t below,uint64_t above){
    const std::string name="closed builders merged"; Builder o, c, m; o.AddValues(ordinary.data(),ordinary.size()); c.AddValues(v.data(),v.size());
    const uint64_t n=v.size(), k=ordinary.size(); const float lo=std::numeric_limits<float>::infinity();   // no values to look for
    bool ok=closedStateOk(name+", before",c,n,lo,-lo,below,above);
    m.Merge(c); ok=closedStateOk(name+", into an empty one",m,n,lo,-lo,below,above) && ok;
    m.Merge(o); ok=closedStateOk(name+", then an ordinary one",m,n+k,lo,-lo,below,above) && ok;
    o.Merge(c); ok=closedStateOk(name+", into an ordinary one",o,n+k,lo,-lo,below,above) && ok;
    o.Merge(m); ok=closedStateOk(name+", two closed ones",o,2*n+2*k,lo,-lo,2*below,2*above) && ok;
    gCompared+=5; std::printf("%-44s %7zu values: %s\n",name.c_str(),size_t(n+k),ok?"closed":"WRONG");
}
#endif

int main(){
#if defined(__SSE2__)
    std::printf("block loop: SSE2\n");
#else
    std::printf("block loop: scalar\n");
#endif
    const float nan=std::numeric_limits<float>::quiet_NaN(), inf=std::numeric_limits<float>::infinity();
    const float big=std::numeric_limits<float>::max(), tiny=std::numeric_limits<float>::denorm_min();
    const size_t N=60000; std::mt19937 g(1);
    std::normal_distribution<float> normal(0.f,1.f);
    auto make=[&](const std::function<float(size_t)>& f){ std::vector<float> v(N); for(size_t i=0;i<N;i++) v[i]=f(i); return v; };
    // (one draw a statement wherever a value takes several: the order of the operands' evaluation is not specified)
    const std::vector<float> camera=make([&](size_t){ float v=std::max(0.f,110.f+12.f*normal(g)); if(g()%50==0) v+=float(g()%4000); return std::floor(v); });

    // --- ordinary data ---
    check("integers",camera);
    check("scaled",make([&](size_t i){ return camera[i]*0.0137f-3.1f; }));
    check("signed noise",make([&](size_t){ return normal(g)*250.f; }));
    check("outliers",make([&](size_t i){ return g()%5000==0?camera[i]*1e6f*(g()%2?1.f:-1.f):camera[i]*1e-3f; }));
    { // ranges so narrow that the bins' upper limit is rounded: their width is then no power of two, and a bin
      // formula that rounds in another order (such as (v-min)*1000/(max-min), or v/width-min/width) gives other bins
      std::mt19937 own(2); std::normal_distribution<float> noise(0.f,1.f);
      check("a narrow range far from zero",make([&](size_t){ return 30000.f+0.01f*noise(own); }));
      check("a narrow range farther from zero",make([&](size_t){ return 1e6f+0.4f*noise(own); })); }
    check("constant",std::vector<float>(N,42.5f));
    check("zeros, then data",make([&](size_t i){ return i<5000?0.f:camera[i]; }));
    check("two values",make([&](size_t){ return g()%2?1.f:2.f; }));

    // --- ranges that move in the middle of a call ---
    check("growing to the right",make([&](size_t i){ return float(i)*0.37f+float(g()%7); }));
    check("growing to the left",make([&](size_t i){ return -float(i)*0.37f-float(g()%7); }));
    check("growing on both sides",make([&](size_t i){ return (g()%2?1.f:-1.f)*float(i)*std::exp(float(i)/9000.f); }));
    check("one step right, one step left",make([&](size_t i){ return camera[i]+(i==20001?5e4f:i==40003?-3e6f:0.f); }));

    // --- the bins' limits: the lower one is inside, the upper one is not; the values next to both and the bins' edges ---
    { std::vector<float> v={0.f,1.f}; Builder b; b.AddValues(v.data(),2); const float lo=b.mImpl->mBinValueMin, hi=b.mImpl->mBinValueMax, d=b.mImpl->GetValueDelta();
      for(size_t i=0;i<2000;i++){ const float e=lo+float(i%1000)*d; v.push_back(e); v.push_back(std::nextafter(e,big)); if(i%1000) v.push_back(std::nextafter(e,-big)); }
      for(int i=0;i<200;i++) v.push_back(std::nextafter(hi,-big));
      check("bin edges",v); v.push_back(hi); for(int i=0;i<200;i++) v.push_back(float(i)*0.005f);
      check("bin edges, then the upper limit",v); }

    // --- special values ---
    check("+0 and -0",make([&](size_t i){ return i%3==0?-0.f:i%3==1?0.f:(i<3000?0.f:float(i%5)-2.f); }));
    check("denormals",make([&](size_t){ return tiny*float(g()%5000); }));
    check("denormals and small values",make([&](size_t i){ return i<20000?tiny*float(g()%900):1e-38f*normal(g); }));
    auto huge=[&](float scale){ const float sign=g()%2?1.f:-1.f; const float part=float(g()%1000)/1000.f; return sign*scale*part; };
    check("huge values",make([&](size_t i){ return i<9000?normal(g):huge(1e34f); }));
    // the largest float, then the lowest: the bins' limits are then not finite, and nothing moves them any more
    check("the largest floats",make([&](size_t i){ return i<9000?normal(g):i==9000?big:i==9001?-big:huge(big); }));
    check("-1e34, then small values",make([&](size_t i){ return i==0?-1e34f:normal(g); }));   // a bin size of 1e31 in one step
    check("few NaN",make([&](size_t i){ return g()%997==0?nan:camera[i]; }));
    check("many NaN",make([&](size_t i){ return g()%2?nan:camera[i]; }));
    check("NaN beside values that move the bins",make([&](size_t i){ return g()%5==0?nan:float(i)*0.9f; }));
    check("NaN beside falling values",make([&](size_t i){ return g()%5==0?nan:1e5f-float(i)*0.9f; }));
    check("NaN first",make([&](size_t i){ return i==0?nan:camera[i]; }));
    check("NaN after one value",make([&](size_t i){ return i>0&&i<500?nan:camera[i]; }));
    check("NaN only",std::vector<float>(5000,nan));
    check("+inf only",std::vector<float>(5000,inf));
    check("-inf only",std::vector<float>(5000,-inf));
    check("NaN first, then infinities",make([&](size_t i){ return i==0?nan:i%7==0?inf:i%11==0?-inf:camera[i]; }));
    check("-inf among values",make([&](size_t i){ return i==10007||i==30011?-inf:camera[i]; }));

    // --- few values ---
    for(size_t n=1;n<=9;n++) check(std::to_string(n)+" values",std::vector<float>(camera.begin(),camera.begin()+n));
    check("no values",std::vector<float>());

    // --- uint32: converted to float as AddValue's caller does (rounded above 2^24) ---
    auto makeU=[&](const std::function<uint32_t(size_t)>& f){ std::vector<bpUInt32> v(N); for(size_t i=0;i<N;i++) v[i]=f(i); return v; };
    check("uint32",makeU([&](size_t i){ return uint32_t(camera[i]); }));
    check("uint32 around 2^24",makeU([&](size_t){ return (1u<<24)-2000u+uint32_t(g()%4000); }));
    check("uint32, whole range",makeU([&](size_t){ return uint32_t(g()); }));
    check("uint32, largest values",makeU([&](size_t i){ return i%2?0xffffffffu-uint32_t(g()%700):uint32_t(g()%3); }));

    // --- a builder that already holds a merged histogram ---
    auto merged=[&](auto& b){ typename std::remove_reference<decltype(b)>::type other; for(size_t i=0;i<5000;i++) other.AddValue(camera[i]*3.f-500.f); b.Merge(other); };
    check("after a merge",camera,[&](auto& b){ for(size_t i=0;i<3000;i++) b.AddValue(camera[i]); merged(b); });
    check("after a merge into an empty builder",camera,merged);

    // --- upstream never returns: +inf, -inf ---
    auto noise=make([&](size_t){ return 100.f+10.f*normal(g); });
    auto with=[&](std::vector<float> v,size_t at,float x){ v[at]=x; return v; };
    const std::vector<float> five(N,5.f);
    closes("+inf in the middle",with(noise,300,inf),300);
    closes("+inf first",with(noise,0,inf),1);
    closes("+inf after a constant",with(five,300,inf),300);
    closes("+inf in 10%",make([&](size_t i){ return i%10==5?inf:noise[i]; }),5);
    closes("-inf first",with(noise,0,-inf),1);
    closes("-inf after a constant",with(five,300,-inf),300);
    closes("+inf, then -inf and NaN",make([&](size_t i){ return i==200?inf:i>200&&i%7==0?-inf:i>200&&i%11==0?nan:noise[i]; }),200);
    closes("+inf and -inf only",make([&](size_t i){ return i%3==1?-inf:inf; }),1);
    // --- a float beyond the integers' range ---
    closes("5, then 1e19",with(std::vector<float>(N,1e19f),0,5.f),1);
    closes("the largest float first",with(noise,0,big),1);
    closes("1e30, then 1.1e30, then noise",with(with(noise,0,1e30f),1,1.1e30f),1,false);
    { // the limit of what closed bins hold, 1e33: itself inside, the next float and larger ones counted apart
      const float most[]={kMaxLimit,-kMaxLimit,std::nextafter(kMaxLimit,big),-std::nextafter(kMaxLimit,big),5e33f,-5e33f,9e32f};
      closes("1e30, then 1.1e30, then up to 1e33",make([&](size_t i){ return i==0?1e30f:i==1?1.1e30f:i%50==7?most[(i/50)%7]:noise[i]; }),1,false); }
    // --- neighbouring floats below a power of two: upstream's exclusive upper limit rounds to the largest value ---
    closes("16777215, then 16777216",with(std::vector<float>(N,16777216.f),0,16777215.f),2,false);
    closes("0.99999994, then 1",with(std::vector<float>(N,1.f),0,std::nextafter(1.f,0.f)),2,false);
    // --- merges ---
    mergeCloses("all 1e19 merged into all 5",five,std::vector<float>(N,1e19f));
    mergeCloses("all 1.1e30 merged into all 1e30",std::vector<float>(N,1e30f),std::vector<float>(N,1.1e30f),false);

#if !defined(__aarch64__)
    closedMerges(camera,make([&](size_t i){ return i==200||i==900?inf:i==300?-inf:noise[i]; }),1,2);
#endif

    // --- the block loop is what counts the values inside the bins ---
    { Builder b; b.AddValue(0.f); b.AddValue(1.f); std::vector<bpUInt32> counts; std::vector<float> v(1003,0.25f);
      const size_t all=b.mImpl->AddRun(v.data(),v.size(),counts); v[501]=99.f; const size_t part=b.mImpl->AddRun(v.data(),v.size(),counts);
      v[501]=nan; const size_t withNan=b.mImpl->AddRun(v.data(),v.size(),counts);
      const bool ok=all==1000 && part==500 && withNan==1000 && b.mImpl->mCountTotal==2502;
      std::printf("the block loop's runs: %zu, %zu and %zu of 1003 values: %s\n",all,part,withNan,ok?"ok":"FAIL (expected 1000, 500 and 1000)"); gFail+=!ok; }

    std::printf("histogramTest: %s (%d comparisons, %d failed)\n",gFail?"FAILED":"PASSED",gCompared,gFail);
    return gFail?1:0;
}
