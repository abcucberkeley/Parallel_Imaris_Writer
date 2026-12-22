// Histogram test: ImarisWriter's adaptive histogram (float32, uint32), filled by its block call AddValues
// (third_party/imariswriter/README.md), against AddValue on each value in order.
//
// Each case feeds the same values to two builders, one by one and in calls of many lengths, and compares the
// whole state after every call: bin counts, bin limits (every bit), smallest and largest value, total.
//
//   values : integers, scaled integers, signed noise, outliers, narrow ranges far from zero, constant, two values, bin limits, +0 and -0,
//            denormals, huge values, the largest floats, NaN (first, few, many, all), infinities, values that move the bins
//            left and right in the middle of a call, uint32 (above 2^24 too), a builder that was merged into.
//   calls  : everything at once, fixed lengths from 1 to 4097, random lengths.
//   run    : the block loop itself takes all values inside the bins and stops at the first four with one outside.
//
// Not cases here, since AddValue does not return from them (upstream's behaviour): +inf among finite values,
// and some orders of -inf or of values above about 1e19 with others.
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
#include <vector>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif
#define private public   // the builder's state (every standard header bpHistogram.cxx includes is included above)
#include "bpHistogram.cxx"
#undef private

typedef bpHistogramBuilderAdaptive Builder;
static int gFail=0, gCompared=0;

static bool sameBits(float a,float b){ return std::memcmp(&a,&b,sizeof(a))==0; }
static bool sameValue(float a,float b){ return a==b || (a!=a && b!=b); }   // +0 == -0: no result depends on a zero's sign
static std::string difference(const Builder& one,const Builder& block){
    const auto &a=*one.mImpl, &b=*block.mImpl; char s[200];
    if(a.mCountTotal!=b.mCountTotal){ std::snprintf(s,sizeof(s),"total %llu, not %llu",(unsigned long long)b.mCountTotal,(unsigned long long)a.mCountTotal); return s; }
    if(!sameBits(a.mBinValueMin,b.mBinValueMin) || !sameBits(a.mBinValueMax,b.mBinValueMax)){
        std::snprintf(s,sizeof(s),"bins from %.9g to %.9g, not %.9g to %.9g",b.mBinValueMin,b.mBinValueMax,a.mBinValueMin,a.mBinValueMax); return s; }
    if(!sameValue(a.mValueMin,b.mValueMin) || !sameValue(a.mValueMax,b.mValueMax)){
        std::snprintf(s,sizeof(s),"values from %.9g to %.9g, not %.9g to %.9g",b.mValueMin,b.mValueMax,a.mValueMin,a.mValueMax); return s; }
    for(size_t i=0;i<a.mBinCounts.size();i++) if(a.mBinCounts[i]!=b.mBinCounts[i]){
        std::snprintf(s,sizeof(s),"bin %zu holds %llu, not %llu",i,(unsigned long long)b.mBinCounts[i],(unsigned long long)a.mBinCounts[i]); return s; }
    return "";
}

// v to both builders in calls whose lengths next() gives; start prepares each builder first
template<typename T>
static bool feed(const std::string& name,const std::vector<T>& v,const std::function<size_t()>& next,const std::function<void(Builder&)>& start){
    Builder one, block; if(start){ start(one); start(block); }
    for(size_t i=0;i<v.size();){
        const size_t n=std::min(next(),v.size()-i);
        for(size_t k=0;k<n;k++) one.AddValue(static_cast<bpFloat>(v[i+k]));
        block.AddValues(v.data()+i,n);
        const std::string d=difference(one,block); gCompared++;
        if(!d.empty()){ gFail++; std::printf("  FAIL %s: after values %zu to %zu: %s\n",name.c_str(),i,i+n,d.c_str()); return false; }
        i+=n;
    }
    return true;
}
template<typename T>
static void check(const std::string& name,const std::vector<T>& v,const std::function<void(Builder&)>& start=nullptr){
    bool ok=feed<T>(name+", one call",v,[&]{ return v.size(); },start);
    for(size_t n:{1,2,3,4,5,7,63,64,65,66,67,68,256,1000,4095,4096,4097})
        ok=feed<T>(name+", calls of "+std::to_string(n),v,[&]{ return n; },start) && ok;
    std::mt19937 g(7);
    for(int r=0;r<4;r++) ok=feed<T>(name+", calls of random length",v,[&]{ return size_t(1)+g()%(r%2?300:9000); },start) && ok;
    std::printf("%-44s %7zu values: %s\n",name.c_str(),v.size(),ok?"equal":"DIFFERENT");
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
    // the largest float, then the lowest: the bins' limits are then not finite, and AddValue moves them no more
    check("the largest floats",make([&](size_t i){ return i<9000?normal(g):i==9000?big:i==9001?-big:huge(big); }));
    check("few NaN",make([&](size_t i){ return g()%997==0?nan:camera[i]; }));
    check("many NaN",make([&](size_t i){ return g()%2?nan:camera[i]; }));
    check("NaN beside values that move the bins",make([&](size_t i){ return g()%5==0?nan:float(i)*0.9f; }));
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
    { Builder other; for(size_t i=0;i<5000;i++) other.AddValue(camera[i]*3.f-500.f);
      check("after a merge",camera,[&](Builder& b){ for(size_t i=0;i<3000;i++) b.AddValue(camera[i]); b.Merge(other); });
      check("after a merge into an empty builder",camera,[&](Builder& b){ b.Merge(other); }); }

    // --- the block loop is what counts the values inside the bins ---
    { Builder b; b.AddValue(0.f); b.AddValue(1.f); std::vector<bpUInt32> counts; std::vector<float> v(1003,0.25f);
      const size_t all=b.mImpl->AddRun(v.data(),v.size(),counts); v[501]=99.f; const size_t part=b.mImpl->AddRun(v.data(),v.size(),counts);
      v[501]=nan; const size_t withNan=b.mImpl->AddRun(v.data(),v.size(),counts);
      const bool ok=all==1000 && part==500 && withNan==1000 && b.mImpl->mCountTotal==2502;
      std::printf("the block loop's runs: %zu, %zu and %zu of 1003 values: %s\n",all,part,withNan,ok?"ok":"FAIL (expected 1000, 500 and 1000)"); gFail+=!ok; }

    std::printf("histogramTest: %s (%d comparisons, %d failed)\n",gFail?"FAILED":"PASSED",gCompared,gFail);
    return gFail?1:0;
}
