// PIW never loads HDF5 filter plugins: it registers its own LZ4 filter (id 32004) and reads and writes the chunks
// raw. A filter lookup before that registration (H5Zfilter_avail, here and in ImarisWriter) would otherwise search
// the plugin path, to which HDF5 2.x's default adds /usr/local/lib/plugin. Called before the first lookup on every
// path (the converter, PIW's own writers, the single-file finisher); the state is the library's, set once.
#ifndef PIW_H5PLUGINS_H
#define PIW_H5PLUGINS_H
#include "hdf5.h"

inline void piwNoFilterPlugins(){
    static const bool done = (H5PLset_loading_state(0), true);
    (void)done;
}
#endif
