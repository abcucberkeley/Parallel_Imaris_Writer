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
// 3. Limits that are infinite or NaN where upstream returns (NaN as the first value, -inf after ordinary values, all
//    infinities where the cast lets it return, huge finite values): the changed builder's state stays upstream's, but
//    its histogram comes from closed bins it keeps from that value on, checked as in 2. Builders are also merged as
//    the converter merges those of a volume: if the merged histogram's limits are finite, it is upstream's bit for
//    bit, also with a builder in it whose own limits are not.
//
// 4. bpHistogram::GetBin, by which the time points' histograms are joined for the ColorRange: upstream's bin wherever
//    upstream's cast to an integer is defined and gives a bin; bin 0 for a position that is infinite or NaN; and the
//    number of bins, for no bin, where rounding takes a value below the upper limit past the last one.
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
template<class A,class B> static std::string stateDifference(const A& a,const B& b){
    char s[200];
    if(a.mCountTotal!=b.mCountTotal){ std::snprintf(s,sizeof(s),"total %llu, not %llu",(unsigned long long)b.mCountTotal,(unsigned long long)a.mCountTotal); return s; }
    if(!sameBits(a.mBinValueMin,b.mBinValueMin) || !sameBits(a.mBinValueMax,b.mBinValueMax)){
        std::snprintf(s,sizeof(s),"bins from %.9g to %.9g, not %.9g to %.9g",b.mBinValueMin,b.mBinValueMax,a.mBinValueMin,a.mBinValueMax); return s; }
    if(!b.mIsClosed && (!sameValue(a.mValueMin,b.mValueMin) || !sameValue(a.mValueMax,b.mValueMax))){
        std::snprintf(s,sizeof(s),"values from %.9g to %.9g, not %.9g to %.9g",b.mValueMin,b.mValueMax,a.mValueMin,a.mValueMax); return s; }
    for(size_t i=0;i<a.mBinCounts.size();i++) if(a.mBinCounts[i]!=b.mBinCounts[i]){
        std::snprintf(s,sizeof(s),"bin %zu holds %llu, not %llu",i,(unsigned long long)b.mBinCounts[i],(unsigned long long)a.mBinCounts[i]); return s; }
    return "";
}

template<class A,class B> static std::string difference(const A& first,const B& second){ return stateDifference(*first.mImpl,*second.mImpl); }

static std::string closedDifference(const Builder::cImpl& a,const Builder::cImpl& b){
    if(a.mIsClosed!=b.mIsClosed) return "closed bins in one only";
    if(a.mCountBelow!=b.mCountBelow || a.mCountAbove!=b.mCountAbove) return "other counts beyond the bins";
    if(!a.mUsable!=!b.mUsable) return "bins for finite limits in one only";
    if(!a.mUsable) return "";
    std::string d=stateDifference(*a.mUsable,*b.mUsable); if(d.empty()) d=closedDifference(*a.mUsable,*b.mUsable);
    return d.empty() ? d : "bins for finite limits: "+d;
}
static std::string closedDifference(const Builder& one,const Builder& block){ return closedDifference(*one.mImpl,*block.mImpl); }
static bool isFinite(const upstream::bpHistogram& h){ return std::isfinite(h.GetMin()) && std::isfinite(h.GetMax()); }
// The histogram a file gets, where upstream's has finite limits: its limits (every bit) and bins.
static std::string histogramDifference(const Upstream& up,const Builder& b){
    const auto x=up.GetHistogram(); const auto y=b.GetHistogram(); if(!isFinite(x)) return "";   // see finiteOk
    if(!sameBits(x.GetMin(),y.GetMin()) || !sameBits(x.GetMax(),y.GetMax()) || x.GetNumberOfBins()!=y.GetNumberOfBins()) return "GetHistogram: other limits or number of bins";
    for(size_t i=0;i<x.GetNumberOfBins();i++) if(x.GetCount(i)!=y.GetCount(i)) return "GetHistogram: other counts";
    return "";
}
static bool failed(const std::string& name,const std::string& what){ gFail++; std::printf("  FAIL %s: %s\n",name.c_str(),what.c_str()); return false; }

static const float kMaxLimit=1e33f;   // closed bins count values beyond it apart

// Closed bins and the file's histogram of them: every value counted, finite limits around the finite values lo to hi,
// and the infinities (and NaN, below) in the file's end bins.
static bool closedStateOk(const std::string& name,const Builder::cImpl& s,const bpHistogram& h,uint64_t total,float lo,float hi,uint64_t below,uint64_t above){
    char t[260];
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
static bool closedStateOk(const std::string& name,const Builder& b,uint64_t total,float lo,float hi,uint64_t below,uint64_t above){
    return closedStateOk(name,*b.mImpl,b.GetHistogram(),total,lo,hi,below,above);
}
struct Seen { float lo=std::numeric_limits<float>::infinity(), hi=-lo; uint64_t n=0, below=0, above=0;
    void add(float x){ n++; if(x>kMaxLimit) above++; else if(!(x>=-kMaxLimit)) below++; else { lo=std::min(lo,x); hi=std::max(hi,x); } } };
static int gUnusable=0;
// Where the limits of upstream's histogram are not finite: b's histogram is the one of its bins for that, and they are
// right. (Merged builders: a merge adds each bin's values at its middle, so the limits may not hold seen's ends.)
static std::string finiteDifference(const std::string& name,const Upstream& up,const Builder& b,const Seen& seen,bool merged){
    if(isFinite(up.GetHistogram())) return "";
    gUnusable++; const auto h=b.GetHistogram(); char t[120];
    if(!b.mImpl->mUsable){ std::snprintf(t,sizeof(t),"histogram from %g to %g",h.GetMin(),h.GetMax()); return t; }
    const float none=std::numeric_limits<float>::infinity();
    return closedStateOk(name,*b.mImpl->mUsable,h,seen.n,merged?none:seen.lo,merged?-none:seen.hi,seen.below,seen.above) ? "" : "bins for finite limits";
}
// ---- 1. upstream's AddValue returns ----

struct Nothing { template<class B> void operator()(B&) const {} };

// v to the three builders in calls whose lengths next() gives; start prepares each builder first
template<typename T,class Start>
static bool feed(const std::string& name,const std::vector<T>& v,const std::function<size_t()>& next,const Start& start){
    Upstream up; Builder one, block; start(one); start(block);
    if(one.mImpl->mIsClosed) return failed(name,"the bins are closed at the start");
    start(up); Seen seen; seen.n=up.mImpl->mCountTotal;
    for(size_t i=0;i<v.size();){
        const size_t n=std::min(next(),v.size()-i);
        for(size_t k=0;k<n;k++){
            const bpFloat x=static_cast<bpFloat>(v[i+k]); one.AddValue(x);
            if(one.mImpl->mIsClosed) return failed(name,"value "+std::to_string(i+k)+" closed the bins");   // and does not go to upstream's
            up.AddValue(x); seen.add(x);
        }
        block.AddValues(v.data()+i,n);
        std::string d=difference(up,one); if(!d.empty()) d="AddValue: "+d;
        if(d.empty()){ d=difference(one,block); if(d.empty()) d=closedDifference(one,block); if(!d.empty()) d="AddValues: "+d; }
        gCompared++;
        if(!d.empty()) return failed(name,"after values "+std::to_string(i)+" to "+std::to_string(i+n)+": "+d);
        i+=n;
    }
    std::string d=histogramDifference(up,block); if(d.empty()) d=finiteDifference(name,up,block,seen,false);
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

// The bins of a builder that a value which closes it goes on with: those for finite limits, if it has them.
struct State { std::vector<bpUInt64> bins; float lo, hi; uint64_t total, below, above;
    explicit State(const Builder& b){ const auto& s=b.mImpl->mUsable?*b.mImpl->mUsable:*b.mImpl;
        bins=s.mBinCounts; lo=s.mBinValueMin; hi=s.mBinValueMax; total=s.mCountTotal; below=s.mCountBelow; above=s.mCountAbove; } };
// b, which x closed, is what these bins give when they are closed and then get x: no count moved or lost.
static bool closedFrom(const std::string& name,const State& before,float x,const Builder& b){
    if(!(std::fabs(before.lo)<=kMaxLimit) || !(std::fabs(before.hi)<=kMaxLimit)) return failed(name,"no bins with usable limits before the closing value");
    Builder want; auto& w=*want.mImpl; w.mBinCounts=before.bins; w.mBinValueMin=before.lo; w.mBinValueMax=before.hi;
    w.mCountTotal=before.total; w.mCountBelow=before.below; w.mCountAbove=before.above;
    w.Close(); w.AddValueClosed(x,1);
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

// ---- 3. a volume's builders, merged into an empty one as the converter does ----

// Whether the merged histogram is upstream's (0), one with finite limits instead of upstream's (1), or one for which
// upstream does not return (2); 3: a failure.
static int volume(const std::string& name,const std::vector<std::vector<float> >& v){
    Upstream uboth; Builder both; Seen seen; bool returns=true; gCompared++;
    for(const auto& values:v){
        Upstream u; Builder p, block;
        for(float x:values){ p.AddValue(x); seen.add(x); returns=returns && !p.mImpl->mIsClosed; if(returns) u.AddValue(x); }
        block.AddValues(values.data(),values.size()); both.Merge(block); returns=returns && !both.mImpl->mIsClosed; if(returns) uboth.Merge(u);
    }
    const float none=std::numeric_limits<float>::infinity(); const auto h=both.GetHistogram();
    if(returns){
        std::string d=difference(uboth,both); if(d.empty()) d=histogramDifference(uboth,both); if(d.empty()) d=finiteDifference(name,uboth,both,seen,true);
        if(!d.empty()){ failed(name,d); return 3; }
        if(isFinite(uboth.GetHistogram())) return 0;
    }
    else if(!closedStateOk(name,both,seen.n,none,-none,seen.below,seen.above)) return 3;
    // the limits are about those of the ordinary values
    const float span=seen.hi-seen.lo;
    if(seen.lo<=seen.hi && (h.GetMin()<seen.lo-2*span || h.GetMax()>seen.hi+2*span || h.GetMax()-h.GetMin()<span/2)){
        char t[160]; std::snprintf(t,sizeof(t),"limits %g and %g for values from %g to %g",h.GetMin(),h.GetMax(),seen.lo,seen.hi); failed(name,t); return 3; }
    return returns?1:2;
}
enum Where { kFirst, kLater, kAll };
// Volumes of 3 to 16 builders of noise with special values in the first builder, a later one or all of them. expected: the
// result of volume, or -1 (it depends on the processor or the volume).
static void volumes(const std::string& name,Where where,const std::function<void(std::vector<float>&)>& change,int expected){
    std::mt19937 g(11); std::normal_distribution<float> normal(0.f,1.f); int count[4]={0,0,0,0};
    for(int k=0;k<150;k++){
        std::vector<std::vector<float> > v(3+g()%14);
        for(auto& b:v){ const float middle=200.f+float(g()%400), width=1.f+float(g()%30); b.resize(300); for(float& x:b) x=middle+width*normal(g); }
        const size_t later=1+g()%(v.size()-1);
        for(size_t i=0;i<v.size();i++) if(where==kAll || i==(where==kFirst?0:later)) change(v[i]);
        count[volume(name,v)]++;
    }
    const bool ok=!count[3] && (expected<0 || count[expected]==150); if(!ok) failed(name,"not all volumes give the expected histogram");
    std::printf("%-44s 150 volumes: %d upstream's, %d finite instead, %d upstream never ends: %s\n",name.c_str(),count[0],count[1],count[2],ok?"ok":"WRONG");
}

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
    check("one 3e35",make([&](size_t i){ return i==10007?3e35f:normal(g); }));   // finite bins, an infinite limit of the histogram
    check("one 3e36",make([&](size_t i){ return i==10007?3e36f:std::fabs(normal(g)); }));   // only the upper limit is infinite
    check("one -3.4e38",make([&](size_t i){ return i==10007?-big:normal(g); }));
    check("one 3.4e38",make([&](size_t i){ return i==10007?big:normal(g); }));
    check("-3.4e38 in 10%",make([&](size_t i){ return i%10==5?-big:normal(g); }));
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
    // the second set of bins has the whole call already when the value comes that closes them
    closes("1e34, then 1.1e34 and noise",make([&](size_t i){ return i<200?1e34f:i==200?1.1e34f:noise[i]; }),200,false);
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

    // --- volumes of several builders ---
    auto fill=[](float x){ return [x](std::vector<float>& b){ std::fill(b.begin(),b.end(),x); }; };
    auto put=[](size_t at,float x){ return [at,x](std::vector<float>& b){ b[at]=x; }; };
    volumes("first builder: NaN first",kFirst,put(0,nan),1);
    volumes("first builder: all NaN",kFirst,fill(nan),1);
    volumes("first builder: -inf in it",kFirst,put(100,-inf),1);
    volumes("later builder: NaN in it",kLater,put(100,nan),0);
    volumes("later builder: NaN first",kLater,put(0,nan),0);
    volumes("later builder: all NaN",kLater,fill(nan),0);
    volumes("later builder: NaN, then a constant",kLater,[&](std::vector<float>& b){ std::fill(b.begin(),b.end(),100.f); b[0]=nan; },0);
    volumes("later builder: -inf in it",kLater,put(100,-inf),0);
    for(float x:{-big,big}){ const std::string value=x<0?"-3.4e38":"3.4e38";   // common no-data values
        volumes("all builders: one "+value,kAll,put(100,x),-1);
        volumes("all builders: "+value+" first",kAll,put(0,x),-1);
        volumes("all builders: many "+value,kAll,[&](std::vector<float>& b){ for(float& v:b) if(g()%5==0) v=x; },-1);
        volumes("first builder: one "+value,kFirst,put(100,x),-1);
        volumes("later builder: one "+value,kLater,put(100,x),-1); }
    volumes("all builders: one 3e33",kAll,put(100,3e33f),-1);   // just beyond the limit from which on there are two sets
    volumes("all builders: NaN first or one +inf",kAll,[&](std::vector<float>& b){ if(g()%2) b[0]=nan; else b[100]=inf; },-1);
    if(!gUnusable) failed("limits","no case had infinite or NaN limits");

    // --- the block loop is what counts the values inside the bins ---
    { Builder b; b.AddValue(0.f); b.AddValue(1.f); std::vector<bpUInt32> counts; std::vector<float> v(1003,0.25f);
      const size_t all=b.mImpl->AddRun(v.data(),v.size(),counts); v[501]=99.f; const size_t part=b.mImpl->AddRun(v.data(),v.size(),counts);
      v[501]=nan; const size_t withNan=b.mImpl->AddRun(v.data(),v.size(),counts);
      const bool ok=all==1000 && part==500 && withNan==1000 && b.mImpl->mCountTotal==2502;
      std::printf("the block loop's runs: %zu, %zu and %zu of 1003 values: %s\n",all,part,withNan,ok?"ok":"FAIL (expected 1000, 500 and 1000)"); gFail+=!ok; }

    // --- the bin of a value in the layout that joins the time points ---
    { bpHistogram ours(0.f,1.f,std::vector<bpUInt64>(65536)); upstream::bpHistogram theirs(0.f,1.f,std::vector<bpUInt64>(65536)); size_t none=0, zero=0, wrong=0; std::mt19937 own(3);
      auto bin=[&](float lo,float hi,float v){ ours.mMin=lo; ours.mMax=hi; return ours.GetBin(v); };
      gCompared+=6; if(bin(0.f,3e35f,1e34f)!=0 || bin(-3e38f,3e38f,100.f)!=0 || bin(-2e7f,1.f,0.5f)!=65536 || bin(0.f,3e35f,-1.f)!=0 ||
                       bin(0.f,3e35f,3e35f)!=65535 || bin(0.f,3e35f,1e33f)!=218) failed("GetBin","not the expected bins");
      for(int k=0;k<300000;k++){
          float v[3]; for(float& x:v) x=std::ldexp(float(own()%16777216)-8388608.f,int(own()%(k%2?12:125))-(k%2?12:20)); std::sort(v,v+3);
          const float position=(v[1]-v[0])*65536.f/(v[2]-v[0]+1); const size_t b=bin(v[0],v[2],v[1]); gCompared++;
          if(v[1]<=v[0] || v[1]>=v[2] || position<65536.f){ theirs.mMin=v[0]; theirs.mMax=v[2]; wrong+=b!=theirs.GetBin(v[1]); }
          else if(position==65536.f){ none++; wrong+=b!=65536; }
          else { zero++; wrong+=b!=0; } }
      std::printf("GetBin: 300000 values, %zu without a bin, %zu with an infinite position: %s\n",none,zero,wrong?"WRONG":"ok");
      if(wrong || !none || !zero) failed("GetBin","other bins than upstream's, or not every kind of value"); }

    // --- the same for small float32 ranges, and the decimals of their limits ---
    { const bpHistogram layout(0.f,1.f,std::vector<bpUInt64>(65536)), tiny(-1e-4f,1e-4f,std::vector<bpUInt64>(65536)); gCompared+=12;
      if(layout.GetBin(0.25f,0)!=16384 || layout.GetBin(0.5f,0)!=32768 || layout.GetBin(1.f,0)!=65535 || tiny.GetBin(0.f,0)!=32768)
          failed("GetBin","not the expected bins for a small range");
      if(bpLimitDecimals(0.f,1000.f)!=3 || bpLimitDecimals(0.f,1.f)!=3 || bpLimitDecimals(0.f,0.9f)!=4 || bpLimitDecimals(100.f,100.5f)!=4 ||
         bpLimitDecimals(-0.5f,-0.5f)!=4 || bpLimitDecimals(0.f,0.f)!=3 || bpLimitDecimals(0.f,2e-4f)!=7 || bpLimitDecimals(0.f,nan)!=3)
          failed("bpLimitDecimals","not the expected numbers of decimals"); }

    std::printf("histogramTest: %s (%d comparisons, %d failed)\n",gFail?"FAILED":"PASSED",gCompared,gFail);
    return gFail?1:0;
}
