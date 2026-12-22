#ifndef PIW_H5HANDLE_H
#define PIW_H5HANDLE_H
#include "hdf5.h"

// An HDF5 handle that is closed on every way out, an exception included.
class H5Handle {
public:
    typedef herr_t (*Close)(hid_t);
    H5Handle(hid_t id,Close close):mId(id),mClose(close){}
    ~H5Handle(){ close(); }
    operator hid_t() const { return mId; }
    bool close(){ const hid_t id=mId; mId=-1; return id<0||mClose(id)>=0; }   // once; true also when there is none
private:
    H5Handle(const H5Handle&); H5Handle& operator=(const H5Handle&);
    hid_t mId; Close mClose;
};

#endif
