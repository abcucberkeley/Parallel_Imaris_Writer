// parallelimariswriter: the command line of src/cli.cpp (the conversion is piw::convert in src/converter.cpp).
#include "parallelimariswriter.h"
#include <signal.h>

#ifdef __MINGW32__
// The MinGW-w64 runtime's startup code expands wildcards in the arguments before main (by default in the
// toolchains PIW is built with), so a \\?\ folder, or any argument holding * or ?, reached the program rewritten
// (or matched against the current folder). Defining this turns that off: every argument arrives as typed, as on
// Linux and macOS.
extern "C" { int _dowildcard = 0; }
#endif

int main(int argc, char** argv){
#ifdef SIGXFSZ
    // Past a file-size limit (ulimit -f) a write then fails (EFBIG) and the conversion ends with an
    // error and removes its partial output, instead of the signal ending the process (Python ignores
    // it too).
    signal(SIGXFSZ, SIG_IGN);
#endif
    return piw::runCli(argc, argv);
}
